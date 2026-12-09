package ptr

import (
	"context"
	"database/sql"
	"errors"
	"time"
)

const bulkReservationSchema = `
CREATE TABLE IF NOT EXISTS contrib_revision (id INTEGER PRIMARY KEY CHECK (id=1), revision INTEGER NOT NULL);
INSERT OR IGNORE INTO contrib_revision VALUES(1,0);
CREATE TABLE IF NOT EXISTS contrib_reservations (
 hash BLOB NOT NULL, ideal TEXT NOT NULL, spelling TEXT NOT NULL, owner TEXT NOT NULL, expires INTEGER NOT NULL,
 PRIMARY KEY(hash,ideal)
);
CREATE TABLE IF NOT EXISTS contrib_canonical (
 hash BLOB NOT NULL, ideal TEXT NOT NULL, item_id INTEGER NOT NULL UNIQUE,
 PRIMARY KEY(hash,ideal)
);
CREATE TRIGGER IF NOT EXISTS contrib_canonical_items_d AFTER DELETE ON contrib_items
 BEGIN DELETE FROM contrib_canonical WHERE item_id=OLD.id; END;
CREATE TRIGGER IF NOT EXISTS contrib_revision_items_i AFTER INSERT ON contrib_items BEGIN UPDATE contrib_revision SET revision=revision+1; END;
CREATE TRIGGER IF NOT EXISTS contrib_revision_items_u AFTER UPDATE OF status ON contrib_items BEGIN UPDATE contrib_revision SET revision=revision+1; END;
CREATE TRIGGER IF NOT EXISTS contrib_revision_items_d AFTER DELETE ON contrib_items BEGIN UPDATE contrib_revision SET revision=revision+1; END;
CREATE TRIGGER IF NOT EXISTS contrib_revision_log_i AFTER INSERT ON contrib_log BEGIN UPDATE contrib_revision SET revision=revision+1; END;
CREATE TRIGGER IF NOT EXISTS contrib_revision_log_u AFTER UPDATE ON contrib_log BEGIN UPDATE contrib_revision SET revision=revision+1; END;
CREATE TRIGGER IF NOT EXISTS contrib_revision_log_d AFTER DELETE ON contrib_log BEGIN UPDATE contrib_revision SET revision=revision+1; END;
CREATE TRIGGER IF NOT EXISTS contrib_revision_res_i AFTER INSERT ON contrib_reservations BEGIN UPDATE contrib_revision SET revision=revision+1; END;
CREATE TRIGGER IF NOT EXISTS contrib_revision_res_d AFTER DELETE ON contrib_reservations BEGIN UPDATE contrib_revision SET revision=revision+1; END;
`

var ErrContribRevision = errors.New("contribution register changed")
var ErrContribReserved = errors.New("this canonical mapping is reserved")

type MappingReservation struct {
	Ideal, Spelling string
}

func (s *ContribStore) Revision(ctx context.Context) (int64, error) {
	var revision int64
	err := s.db.QueryRowContext(ctx, `SELECT revision FROM contrib_revision WHERE id=1`).Scan(&revision)
	return revision, err
}

func (s *ContribStore) Reservations(ctx context.Context, hash []byte) ([]MappingReservation, error) {
	return queryAll(ctx, s.db, func(row *MappingReservation) []any { return []any{&row.Ideal, &row.Spelling} },
		`SELECT ideal,spelling FROM contrib_reservations WHERE hash=? AND expires>?`, hash, time.Now().Unix())
}

func (s *ContribStore) withRevision(ctx context.Context, expected int64, run func(*sql.Tx) error) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	// Take SQLite's writer lock before checking the revision. The resolver
	// runs outside this transaction, so it never takes the engine lock with
	// a connection from this store held.
	res, err := tx.ExecContext(ctx, `UPDATE contrib_revision SET revision=revision WHERE id=1 AND revision=?`, expected)
	if err != nil {
		return err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n != 1 {
		return ErrContribRevision
	}
	if err := run(tx); err != nil {
		return err
	}
	return tx.Commit()
}

func (s *ContribStore) ReserveMapping(ctx context.Context, expected int64, hash []byte, ideal, spelling, owner string, until time.Time) error {
	if len(hash) != 32 || ideal == "" || spelling == "" || owner == "" || !until.After(time.Now()) {
		return errors.New("invalid mapping reservation")
	}
	return s.withRevision(ctx, expected, func(tx *sql.Tx) error {
		if _, err := tx.ExecContext(ctx, `DELETE FROM contrib_reservations WHERE expires<=?`, time.Now().Unix()); err != nil {
			return err
		}
		res, err := tx.ExecContext(ctx, `INSERT OR IGNORE INTO contrib_reservations(hash,ideal,spelling,owner,expires) VALUES(?,?,?,?,?)`, hash, ideal, spelling, owner, until.Unix())
		if err != nil {
			return err
		}
		n, err := res.RowsAffected()
		if err != nil {
			return err
		}
		if n == 0 {
			return ErrContribReserved
		}
		return nil
	})
}

func (s *ContribStore) ReleaseMapping(ctx context.Context, hash []byte, ideal, owner string) error {
	_, err := s.db.ExecContext(ctx, `DELETE FROM contrib_reservations WHERE hash=? AND ideal=? AND owner=?`, hash, ideal, owner)
	return err
}

func (s *ContribStore) StageGuarded(ctx context.Context, it ContribItem, ideal string, check func([]MappingReservation) error) (int64, bool, error) {
	for range 8 {
		revision, err := s.Revision(ctx)
		if err != nil {
			return 0, false, err
		}
		holds, err := s.Reservations(ctx, it.Hash)
		if err != nil {
			return 0, false, err
		}
		if err := check(holds); err != nil {
			return 0, false, err
		}
		var id int64
		var duplicate bool
		err = s.withRevision(ctx, revision, func(tx *sql.Tx) error {
			var spelling string
			err := tx.QueryRowContext(ctx, `SELECT i.tag FROM contrib_canonical c JOIN contrib_items i ON i.id=c.item_id
				WHERE c.hash=? AND c.ideal=?`, it.Hash, ideal).Scan(&spelling)
			if err == nil {
				if spelling != it.Tag {
					return ErrContribReserved
				}
				duplicate = true
				return nil
			}
			if !errors.Is(err, sql.ErrNoRows) {
				return err
			}
			res, err := tx.ExecContext(ctx, insertContribItem, it.Kind, it.Tag, it.Tag2, it.Hash, it.Reason, it.Origin, time.Now().Unix())
			if err != nil {
				return err
			}
			n, err := res.RowsAffected()
			if err != nil {
				return err
			}
			duplicate = n == 0
			if duplicate {
				return nil
			}
			id, err = res.LastInsertId()
			if err != nil {
				return err
			}
			_, err = tx.ExecContext(ctx, `INSERT INTO contrib_canonical(hash,ideal,item_id) VALUES(?,?,?)`, it.Hash, ideal, id)
			return err
		})
		if !errors.Is(err, ErrContribRevision) {
			return id, duplicate, err
		}
	}
	return 0, false, ErrContribRevision
}
