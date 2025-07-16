package test

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/dgraph-io/badger/v3"
	"github.com/seafileltd/dtable-db/cmd/dtable-db/service"
	"github.com/seafileltd/dtable-db/engine/optimizer"
	"github.com/seafileltd/dtable-db/engine/parser"
	bm "github.com/seafileltd/dtable-db/storage/basemanager"
	"github.com/seafileltd/dtable-db/storage/sqltxn"
	"github.com/stretchr/testify/assert"
)

func TestUpdateWithTxn(t *testing.T) {
	baseName := "update"
	uuid, ok := testdata[baseName]
	if !ok {
		t.Fatal("update-base uuid does not existed")
	}
	kvBase, err := bm.GetBase(uuid, false)
	if err != nil {
		t.Error(err)
	}
	bases := optimizer.NewBases()
	bases.KV[uuid] = kvBase
	sqltxn.Init()
	defer sqltxn.Shutdown()
	t.Run("run transaction", func(t *testing.T) {
		id, err := sqltxn.BeginTxn(kvBase)
		assert.Nil(t, err)
		req := &service.QueryRequest{
			Sql: `INSERT INTO InsertTable (名称) VALUES ('jack');`,
		}
		txwrp, err := sqltxn.GetTxn(id)
		assert.Nil(t, err)
		node, err := parser.Parse(req.Sql)
		assert.Nil(t, err)
		req.Node = node
		_, _, _, err = service.RunQuery(context.Background(), bases, "", "", req, false, txwrp.GetTxn())
		assert.Nil(t, err)

		// other txn cannot read the row cause the txn not committed
		rows, _, err := execOnBase(baseName, "SELECT 名称 FROM InsertTable WHERE 名称 = 'jack'", nil, optimizer.Flags{})
		assert.Nil(t, err)
		assert.Equal(t, 0, len(rows))

		// commit success
		tbNames, err := sqltxn.Commit(id)
		assert.Nil(t, err)
		for name := range tbNames {
			assert.Equal(t, "InsertTable", name)
		}

		// commit finished, other txn can read the row
		rows, _, err = execOnBase(baseName, "SELECT 名称 FROM InsertTable WHERE 名称 = 'jack'", nil, optimizer.Flags{})
		assert.Nil(t, err)
		assert.Equal(t, 1, len(rows))
	})

	t.Run("abort transaction", func(t *testing.T) {
		id, err := sqltxn.BeginTxn(kvBase)
		assert.Nil(t, err)
		req := &service.QueryRequest{
			Sql: `INSERT INTO InsertTable (名称) VALUES ('tommy');`,
		}
		txwrp, err := sqltxn.GetTxn(id)
		assert.Nil(t, err)
		node, err := parser.Parse(req.Sql)
		assert.Nil(t, err)
		req.Node = node
		_, _, _, err = service.RunQuery(context.Background(), bases, "", "", req, false, txwrp.GetTxn())
		assert.Nil(t, err)

		// same txn can read the row
		readReq := &service.QueryRequest{
			Sql: `SELECT 名称 FROM InsertTable WHERE 名称 = 'tommy';`,
		}
		txwrp2, err := sqltxn.GetTxn(id)
		assert.Nil(t, err)
		node, err = parser.Parse(readReq.Sql)
		assert.Nil(t, err)
		readReq.Node = node
		_, data, _, err := service.RunQuery(context.Background(), bases, "", "", readReq, false, txwrp2.GetTxn())
		assert.Nil(t, err)
		var res []Row
		_ = json.Unmarshal(data, &res)
		assert.Equal(t, 1, len(res))

		// abort txn, we should never get the row
		sqltxn.Rollback(id)
		rows, _, err := execOnBase(baseName, `SELECT 名称 FROM InsertTable WHERE 名称 = 'tommy';`, nil, optimizer.Flags{})
		assert.Nil(t, err)
		assert.Equal(t, 0, len(rows))
	})

	t.Run("two write transaction", func(t *testing.T) {
		_, _, err := execOnBase(baseName, `INSERT INTO InsertTable (名称) VALUES ('Sam');`, nil, optimizer.Flags{})
		assert.Nil(t, err)

		// try update data
		tx1, err := sqltxn.BeginTxn(kvBase)
		assert.Nil(t, err)
		req := &service.QueryRequest{
			Sql: `UPDATE InsertTable SET 名称='Sam1'WHERE 名称 = 'Sam';`,
		}
		txwrp, err := sqltxn.GetTxn(tx1)
		assert.Nil(t, err)
		node, err := parser.Parse(req.Sql)
		assert.Nil(t, err)
		req.Node = node
		_, _, _, err = service.RunQuery(context.Background(), bases, "", "", req, false, txwrp.GetTxn())
		assert.Nil(t, err)

		// other txn try to update
		tx2, err := sqltxn.BeginTxn(kvBase)
		assert.Nil(t, err)
		req2 := &service.QueryRequest{
			Sql: `UPDATE InsertTable SET 名称='Sam2'WHERE 名称 = 'Sam';`,
		}
		txwrp2, err := sqltxn.GetTxn(tx2)
		assert.Nil(t, err)
		node, err = parser.Parse(req2.Sql)
		assert.Nil(t, err)
		req2.Node = node
		_, _, _, err = service.RunQuery(context.Background(), bases, "", "", req2, false, txwrp2.GetTxn())
		assert.Nil(t, err)

		// tx1 commit success
		_, err = sqltxn.Commit(tx1)
		assert.Nil(t, err)

		// tx2 should be conflict
		_, err = sqltxn.Commit(tx2)
		assert.Equal(t, badger.ErrConflict, err)
	})
}
