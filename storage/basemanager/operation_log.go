package basemanager

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/seafileltd/dtable-db/cmd/dtable-db/option"
	"github.com/seafileltd/dtable-db/cmd/dtable-db/worker/worker_pool"
	"github.com/seafileltd/dtable-db/engine/sqltypes"
	"github.com/seafileltd/dtable-db/utils"

	"github.com/dgraph-io/ristretto/z"
)

var (
	ErrOpNotFound          = fmt.Errorf("op_id not found")
	ErrRestoreNotSupported = fmt.Errorf("restore not supported")
	opLogDB                *sql.DB
)

type LogTask struct {
	BaseId    string
	OpType    string
	Author    string
	OpTime    int64
	Operation OpLog
	// used for cache
	FirstTime time.Time
	LastTime  time.Time
	// if the row count of operation is more than option.Options.OperationLogMergeThreshold, the merge will be true.
	merge bool
}

func (l *LogTask) Key() string {
	return l.BaseId + l.Operation.key()
}

type OpLog interface {
	// For rows op, the key is table_id.
	// For links op, the key is link_id.
	key() string
	Merge(log OpLog)
}

// logRecordChannel
// used for sending log to worker avoid package loop reference.
var logRecordChannel = make(chan *LogTask, 100)

const AddRowOP = "add_row"
const AddRowsOP = "add_rows"
const UpdateRowOP = "update_row"
const UpdateRowsOP = "update_rows"
const DeleteRowOP = "delete_row"
const DeleteRowsOP = "delete_rows"

// batchRowsOp
// if the row count of an operation is more than configured merge threshold, it will be batchRowsOp.
type batchRowsOp struct {
	Count   int    `json:"count"`
	TableId string `json:"table_id"`
}

func (b *batchRowsOp) Merge(l OpLog) {
	if batch, ok := l.(*batchRowsOp); ok {
		b.Count += batch.Count
	}
}

func (b *batchRowsOp) key() string {
	return b.TableId
}

// noneMergeOp
// it's a none-op struct for implement OpLog interface.
type noneMergeOp int

func (s noneMergeOp) Merge(_ OpLog) {
}

func (s noneMergeOp) key() string {
	return ""
}

type addRowOp struct {
	noneMergeOp `json:"-"`
	RowId       string       `json:"row_id"`
	TableId     string       `json:"table_id"`
	RowData     sqltypes.Row `json:"row_data"`
}

// LogAddRows
// row is a map with column key instead of column name.
// the input row should contains _id.
func LogAddRows(baseId, tableId, author string, rows []sqltypes.Row) {
	if baseId == utils.MetabaseUUID {
		return
	}
	if len(rows) == 1 {
		rowId, _ := rows[0].Get("_id").(string)
		op := &addRowOp{
			RowId:   rowId,
			TableId: tableId,
			RowData: rows[0],
		}
		logRecordChannel <- &LogTask{
			BaseId:    baseId,
			OpType:    AddRowOP,
			OpTime:    time.Now().UnixMilli(),
			Operation: op,
			Author:    author,
		}
	} else {
		op := &batchRowsOp{
			Count:   len(rows),
			TableId: tableId,
		}
		logRecordChannel <- &LogTask{
			BaseId:    baseId,
			OpType:    AddRowsOP,
			OpTime:    time.Now().UnixMilli(),
			Operation: op,
			Author:    author,
			merge:     true,
		}
	}
}

type updateRowOp struct {
	noneMergeOp      `json:"-"`
	RowId            string       `json:"row_id"`
	TableId          string       `json:"table_id"`
	Updated          sqltypes.Row `json:"updated"`
	ModifyColumnKeys []string     `json:"modify_column_keys"`
	OldRow           sqltypes.Row `json:"old_row"`
}

// LogUpdateRows
// updated is a map with column key instead of column name.
func LogUpdateRows(baseId, tableId, author string, columns []string, updated []UpdatedRow, rowId string, oldRow sqltypes.Row) {
	if baseId == utils.MetabaseUUID {
		return
	}
	if len(updated) == 1 {
		op := &updateRowOp{
			RowId:            rowId,
			TableId:          tableId,
			Updated:          updated[0].Data,
			ModifyColumnKeys: columns,
			OldRow:           oldRow,
		}
		logRecordChannel <- &LogTask{
			BaseId:    baseId,
			OpType:    UpdateRowOP,
			OpTime:    time.Now().UnixMilli(),
			Operation: op,
			Author:    author,
		}
	} else {
		op := &batchRowsOp{
			Count:   len(updated),
			TableId: tableId,
		}
		logRecordChannel <- &LogTask{
			BaseId:    baseId,
			OpType:    UpdateRowsOP,
			OpTime:    time.Now().UnixMilli(),
			Operation: op,
			Author:    author,
			merge:     true,
		}
	}
}

type deleteRowOp struct {
	noneMergeOp `json:"-"`
	RowId       string       `json:"row_id"`
	TableId     string       `json:"table_id"`
	RowData     sqltypes.Row `json:"row_data"`
}

type batchDeleteRowsOp struct {
	noneMergeOp `json:"-"`
	RowIds      []string       `json:"row_ids"`
	TableId     string         `json:"table_id"`
	RowDatas    []sqltypes.Row `json:"row_datas"`
}

// LogDeleteRows
// deletedRow is a map with column key instead of column name.
func LogDeleteRows(baseId, tableId, author string, pks []uint64, deletedRows []sqltypes.Row) {
	if baseId == utils.MetabaseUUID {
		return
	}
	if len(pks) == 1 {
		rowId, _ := deletedRows[0].Get("_id").(string)
		op := &deleteRowOp{
			RowId:   rowId,
			TableId: tableId,
			RowData: deletedRows[0],
		}
		logRecordChannel <- &LogTask{
			BaseId:    baseId,
			OpType:    DeleteRowOP,
			OpTime:    time.Now().UnixMilli(),
			Operation: op,
			Author:    author,
		}
	} else if len(pks) <= option.General.OpLogDeleteRestoreThreshold {
		rowIds := make([]string, 0, len(pks))
		for _, r := range deletedRows {
			rowId, _ := r.Get("_id").(string)
			rowIds = append(rowIds, rowId)
		}
		op := &batchDeleteRowsOp{
			TableId:  tableId,
			RowDatas: deletedRows,
			RowIds:   rowIds,
		}
		logRecordChannel <- &LogTask{
			BaseId:    baseId,
			OpType:    DeleteRowsOP,
			OpTime:    time.Now().UnixMilli(),
			Operation: op,
			Author:    author,
		}
	} else {
		op := &batchRowsOp{
			Count:   len(pks),
			TableId: tableId,
		}
		logRecordChannel <- &LogTask{
			BaseId:    baseId,
			OpType:    DeleteRowsOP,
			OpTime:    time.Now().UnixMilli(),
			Operation: op,
			Author:    author,
			merge:     true,
		}
	}
}

const logStmt = "INSERT INTO `dtable_db_op_log` (`base_id`,`op_type`,`op_time`,`operation`,`author`) VALUES(?,?,?,?,?);"
const queryStmt = "SELECT `id`, `base_id`,`op_type`,`op_time`,`operation`,`author` FROM `dtable_db_op_log` WHERE `base_id`=? ORDER BY `id` DESC LIMIT ? OFFSET ?"
const getOpStmt = "SELECT `op_type`,`operation` FROM `dtable_db_op_log` WHERE `id`=? AND `base_id`=?;"

const maxOpMergeInterval int64 = 5 //maximum log_op merge interval time. Unit is second.
const flushFistOpInterval = time.Minute * 5
const flushLastOpInterval = time.Second * 5

var (
	logCollector          *logCollectorPool
	OpLogTestMode         bool // for unit test
	TestOpLogEntries      []OpLogRes
	TestOpLogEntriesMutex sync.Mutex
	TestOpLogWg           = &sync.WaitGroup{}
	// Determined by whether to configure the database,
	// If false, the op_logs won't be sent to worker_pool and be persisted.
	EnableOpLog bool
)

type logCollectorPool struct {
	persistersPool *worker_pool.WorkerPool
	// rowsOpCache base_id+table_id -> LogTask
	rowsOpCache map[string]*LogTask
	// linksOpCache base_id+link_id -> LogTask
	linksOpCache map[string]*LogTask
	closer       *z.Closer
}

func InitLogCollector(db *sql.DB) {
	if db != nil {
		EnableOpLog = true
	}
	opLogDB = db
	logCollector = &logCollectorPool{
		persistersPool: worker_pool.NewWorkerPool(3, logPersister, nil),
		rowsOpCache:    make(map[string]*LogTask),
		linksOpCache:   make(map[string]*LogTask),
		closer:         z.NewCloser(1),
	}

	go logCollector.processLogs()
}

func ShutdownLogCollector() {
	logCollector.closer.SignalAndWait()
	logCollector.persistersPool.Shutdown()
}

// processLogs
// receive any op_logs from LogRecordChannel,
// for single_ops, they will be sent to work_pool directly;
// for batch_ops, they will be temporarily cached for merge and sent to worker_pool periodically.
func (l *logCollectorPool) processLogs() {
	defer l.closer.Done()
	ticker := time.NewTicker(1 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-l.closer.HasBeenClosed():
			return
		case logTask, ok := <-logRecordChannel:
			if !ok {
				return
			}
			if logTask == nil {
				continue
			}
			if !EnableOpLog {
				continue
			}
			opType, merge := checkMerge(logTask)
			if !merge {
				_ = l.persistersPool.Enqueue(logTask)
				continue
			}

			var mp map[string]*LogTask
			if opType == "row" {
				mp = l.rowsOpCache
			} else {
				mp = l.linksOpCache
			}
			k := logTask.Key()
			now := time.Now()
			if cached, ok := mp[k]; ok {
				// there is a cache with same op_type and within the time window, we do merge.
				if logTask.OpType == cached.OpType && logTask.OpTime-cached.OpTime < maxOpMergeInterval*1000 {
					cached.Operation.Merge(logTask.Operation)
					cached.LastTime = now // update last time
				} else {
					// different op_type, we persist them directly, and clear old log.
					_ = l.persistersPool.Enqueue(cached)
					_ = l.persistersPool.Enqueue(logTask)
					delete(mp, k) // remove cache
				}
			} else {
				logTask.FirstTime = now
				logTask.LastTime = now
				mp[k] = logTask
			}
		case now := <-ticker.C:
			var needPersists []*LogTask
			for key, op := range l.rowsOpCache {
				if now.Sub(op.FirstTime) >= flushFistOpInterval || now.Sub(op.LastTime) >= flushLastOpInterval {
					needPersists = append(needPersists, op)
					delete(l.rowsOpCache, key)
				}
			}
			for key, op := range l.linksOpCache {
				if now.Sub(op.FirstTime) >= flushFistOpInterval || now.Sub(op.LastTime) >= flushLastOpInterval {
					needPersists = append(needPersists, op)
					delete(l.linksOpCache, key)
				}
			}
			// send to worker_pool for persist
			for _, t := range needPersists {
				_ = l.persistersPool.Enqueue(t)
			}
		}
	}
}

func checkMerge(newTask *LogTask) (string, bool) {
	switch newTask.OpType {
	case AddRowsOP,
		UpdateRowsOP,
		DeleteRowsOP:
		return "row", newTask.merge
	default:
		return "", false
	}
}

func logPersister(ctx context.Context, task worker_pool.Task) error {
	t, ok := task.(*LogTask)
	if !ok {
		return fmt.Errorf("failed to insert op log: wrong task type (%T)", task)
	}
	db := opLogDB
	content, _ := json.Marshal(t.Operation)

	if OpLogTestMode {
		TestOpLogEntriesMutex.Lock()
		TestOpLogEntries = append(TestOpLogEntries, OpLogRes{
			BaseId:    strings.ReplaceAll(t.BaseId, "-", ""),
			OpTime:    uint64(t.OpTime),
			OpType:    t.OpType,
			Operation: string(content),
			Author:    t.Author,
		})
		TestOpLogEntriesMutex.Unlock()
		TestOpLogWg.Done()
		return nil
	}

	ctx, cancelFunc := context.WithTimeout(ctx, 5*time.Second)
	defer cancelFunc()

	_, err := db.ExecContext(ctx, logStmt, strings.ReplaceAll(t.BaseId, "-", ""), t.OpType, t.OpTime, string(content), t.Author)
	if err != nil {
		return fmt.Errorf("failed to insert op log: %w", err)
	}
	return nil
}

type OpLogRes struct {
	BaseId    string `json:"dtable_uuid"`
	Id        uint64 `json:"id"`
	OpTime    uint64 `json:"op_time"`
	OpType    string `json:"op_type"`
	Author    string `json:"author"`
	Operation string `json:"operation"`
}

func QueryOpLogs(ctx context.Context, baseId string, page int, perPage int) ([]OpLogRes, error) {
	if page < 1 {
		page = 1
	}
	if perPage < 1 {
		perPage = 100
	}
	if perPage > 10000 {
		perPage = 10000
	}
	offset := (page - 1) * perPage

	if OpLogTestMode {
		id := strings.ReplaceAll(baseId, "-", "")
		TestOpLogEntriesMutex.Lock()
		res := make([]OpLogRes, 0, len(TestOpLogEntries))
		for _, op := range TestOpLogEntries {
			if op.BaseId == id {
				res = append(res, op)
			}
		}
		TestOpLogEntriesMutex.Unlock()
		return res, nil
	}

	db := opLogDB

	ctx, cancelFunc := context.WithTimeout(ctx, 5*time.Second)
	defer cancelFunc()

	rows, err := db.QueryContext(ctx, queryStmt, strings.ReplaceAll(baseId, "-", ""), perPage, offset)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, nil
		}
		return nil, err
	}
	defer rows.Close()

	res := make([]OpLogRes, 0, 100)
	for rows.Next() {
		row := OpLogRes{}
		if err := rows.Scan(&row.Id, &row.BaseId, &row.OpType, &row.OpTime, &row.Operation, &row.Author); err != nil {
			if err != sql.ErrNoRows {
				return nil, fmt.Errorf("failed to get op log: %w", err)
			}
		}
		res = append(res, row)
	}
	return res, nil
}

func RestoreOp(ctx context.Context, opId int64, base *Base) error {
	db := opLogDB
	if db == nil {
		return fmt.Errorf("failed to restore operation: database is not configured")
	}
	timeOutCtx, cancelFunc := context.WithTimeout(ctx, 5*time.Second)
	defer cancelFunc()

	row := db.QueryRowContext(timeOutCtx, getOpStmt, opId, strings.ReplaceAll(base.ID, "-", ""))
	var (
		opType    string
		operation string
		err       error
	)
	err = row.Scan(&opType, &operation)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return ErrOpNotFound
		}
		return err
	}

	switch opType {
	case AddRowOP:
		var singleOp addRowOp
		err := json.Unmarshal([]byte(operation), &singleOp)
		if err != nil {
			return fmt.Errorf("failed to parse operation: %w", err)
		}
		return restoreAddRow(ctx, base, singleOp)
	case AddRowsOP:
		return ErrRestoreNotSupported
	case DeleteRowOP:
		var singleOp deleteRowOp
		err = json.Unmarshal([]byte(operation), &singleOp)
		if err != nil {
			return fmt.Errorf("failed to parse operation: %w", err)
		}
		err = restoreDeleteRows(ctx, base, batchDeleteRowsOp{
			RowIds:   []string{singleOp.RowId},
			TableId:  singleOp.TableId,
			RowDatas: []sqltypes.Row{singleOp.RowData},
		})
	case DeleteRowsOP:
		err = canRestore(operation)
		if err != nil {
			return err
		}

		var delOp batchDeleteRowsOp
		err = json.Unmarshal([]byte(operation), &delOp)
		if err != nil {
			return fmt.Errorf("failed to parse operation: %w", err)
		}
		err = restoreDeleteRows(ctx, base, delOp)
	case UpdateRowOP:
		var singleOp updateRowOp
		err = json.Unmarshal([]byte(operation), &singleOp)
		if err != nil {
			return fmt.Errorf("failed to parse operation: %w", err)
		}
		err = restoreUpdateRow(ctx, base, singleOp)
	case UpdateRowsOP:
		return ErrRestoreNotSupported
	default:
		return fmt.Errorf("invalid op for type: %s", opType)
	}
	if err != nil {
		return fmt.Errorf("failed to restore: %w", err)
	}
	return nil
}

func restoreDeleteRows(ctx context.Context, base *Base, op batchDeleteRowsOp) error {
	tx, err := base.NewWriteTx()
	if err != nil {
		return err
	}
	defer tx.Discard()

	table, err := base.GetTableByID(op.TableId, false, tx)
	if err != nil {
		return fmt.Errorf("failed to get table %s: %w", op.TableId, err)
	}

	err = table.Insert(ctx, op.RowDatas, utils.GetUserIdFromContext(ctx), tx)
	if err != nil {
		return err
	}

	return tx.Commit()
}

func restoreAddRow(ctx context.Context, base *Base, op addRowOp) error {
	tx, err := base.NewWriteTx()
	if err != nil {
		return err
	}
	defer tx.Discard()

	table, err := base.GetTableByID(op.TableId, false, tx)
	if err != nil {
		return fmt.Errorf("failed to get table %s: %w", op.TableId, err)
	}
	rowPKs, _, err := table.GetRowPKs([]string{op.RowId}, tx)
	if err != nil {
		return fmt.Errorf("failed to get primary keys: %w", err)
	}
	// if the added row was already removed, we ignored it.
	if len(rowPKs) == 0 {
		return nil
	}

	err = table.Delete(ctx, rowPKs, true, tx, true)
	if err != nil {
		return err
	}
	return tx.Commit()
}

func restoreUpdateRow(ctx context.Context, base *Base, op updateRowOp) error {
	tx, err := base.NewWriteTx()
	if err != nil {
		return err
	}
	defer tx.Discard()

	table, err := base.GetTableByID(op.TableId, false, tx)
	if err != nil {
		return fmt.Errorf("failed to get table %s: %w", op.TableId, err)
	}

	rowPKs, absentIDs, err := table.GetRowPKs([]string{op.RowId}, nil)
	if err != nil {
		return fmt.Errorf("failed to get primary keys: %w", err)
	}
	if len(absentIDs) != 0 {
		// the updated row has been deleted, we ignore it.
		return nil
	}

	bmUpdatedRows := make([]UpdatedRow, 1)
	bmUpdatedRows[0].PKey = rowPKs[0]
	bmUpdatedRows[0].Data = op.OldRow
	err = table.Update(ctx, bmUpdatedRows, utils.GetUserIdFromContext(ctx), tx)
	if err != nil {
		return err
	}
	return tx.Commit()
}

func canRestore(op string) error {
	var mp map[string]interface{}
	err := json.Unmarshal([]byte(op), &mp)
	if err != nil {
		return fmt.Errorf("failed to parse operation %s: %w", op, err)
	}
	if _, ok := mp["count"]; ok {
		return ErrRestoreNotSupported
	}
	return nil
}
