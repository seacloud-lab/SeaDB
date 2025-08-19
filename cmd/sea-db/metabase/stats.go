package metabase

import (
	"context"
	"errors"
	"fmt"
	"math"
	"runtime/debug"
	"time"

	"github.com/seafileltd/sea-db/engine/sqltypes"
	bm "github.com/seafileltd/sea-db/storage/basemanager"

	"github.com/dgraph-io/ristretto/z"
	log "github.com/sirupsen/logrus"
)

var statsCh chan *updateStatsRequest

var updateStatsCloser *z.Closer
var getRowCountCloser *z.Closer

func StatsInit() error {
	needInitStats := false
	basesStatsTable, err := kvMetaBase.GetTableByName("archived_bases_stats", false, nil)
	if err != nil {
		if errors.Is(err, bm.ErrTableNotExist) {
			needInitStats = true
			table, err := kvMetaBase.NewTable("0000", "archived_bases_stats", 0)
			if err != nil {
				return err
			}
			err = table.NewRowSchema()
			if err != nil {
				return err
			}
			err = initArchivedBasesStats(table)
			if err != nil {
				return err
			}
		} else {
			return err
		}
	} else {
		columns := getArchivedBasesStatsColumns()
		err = updateColumns(basesStatsTable, columns)
		if err != nil {
			return err
		}
	}

	tablesStatsTable, err := kvMetaBase.GetTableByName("archived_tables_stats", false, nil)
	if err != nil {
		if errors.Is(err, bm.ErrTableNotExist) {
			needInitStats = true
			table, err := kvMetaBase.NewTable("0001", "archived_tables_stats", 0)
			if err != nil {
				return err
			}
			err = table.NewRowSchema()
			if err != nil {
				return err
			}
			err = initArchivedTablesStats(table)
			if err != nil {
				return err
			}

		} else {
			return err
		}
	} else {
		columns, _ := getArchivedTablesStatsColumns()
		err := updateColumns(tablesStatsTable, columns)
		if err != nil {
			return err
		}
	}

	// We need to populate the stats for existing bases into metabase, since they're not populated in older versions.
	// We only need to do this if we create metabase for the first time.
	if needInitStats {
		err := initStatsAllBases()
		if err != nil {
			return err
		}
	}

	statsCh = make(chan *updateStatsRequest, 64)
	updateStatsCloser = z.NewCloser(1)
	go updateStatsWorker()
	getRowCountCloser = z.NewCloser(1)
	go getRowCountWorker()

	return nil
}

type updateStatsRequest struct {
	uuid      string
	tableName string
}

func initArchivedBasesStats(table *bm.Table) error {
	columns := getArchivedBasesStatsColumns()
	err := table.AddColumns(columns)
	if err != nil {
		return err
	}

	// CreateIndex assumes that the table was already saved to disk before.
	err = table.SaveMetadata(true)
	if err != nil {
		return err
	}

	err = table.CreateIndex(context.Background(), []string{"uuid"})
	if err != nil {
		return err
	}

	err = table.CreateIndex(context.Background(), []string{"storage"})
	if err != nil {
		return err
	}

	err = table.SaveMetadata(false)
	if err != nil {
		return err
	}

	return nil
}

func getArchivedBasesStatsColumns() []*sqltypes.Column {
	var columns []*sqltypes.Column
	column := &sqltypes.Column{Key: "0000", Name: "uuid", Type: "text"}
	columns = append(columns, column)

	column = &sqltypes.Column{Key: "0001", Name: "storage", Type: "float64"}
	columns = append(columns, column)

	return columns
}

func initArchivedTablesStats(table *bm.Table) error {
	columns, indexNames := getArchivedTablesStatsColumns()

	err := table.AddColumns(columns)
	if err != nil {
		return err
	}

	err = table.SaveMetadata(true)
	if err != nil {
		return err
	}

	err = table.CreateIndex(context.Background(), indexNames)
	if err != nil {
		return err
	}

	err = table.SaveMetadata(false)
	if err != nil {
		return err
	}

	return nil
}

func getArchivedTablesStatsColumns() ([]*sqltypes.Column, []string) {
	var columns []*sqltypes.Column
	var indexNames []string
	column := &sqltypes.Column{Key: "0000", Name: "uuid", Type: "text"}
	columns = append(columns, column)
	indexNames = append(indexNames, column.Name)

	column = &sqltypes.Column{Key: "0001", Name: "table_id", Type: "text"}
	columns = append(columns, column)
	indexNames = append(indexNames, column.Name)

	column = &sqltypes.Column{Key: "0002", Name: "table_name", Type: "text"}
	columns = append(columns, column)

	column = &sqltypes.Column{Key: "0003", Name: "rows", Type: "float64"}
	columns = append(columns, column)

	// last_rows records the number of rows when we update table's column statistics.
	// It's used to determine when to update column statistics next time.
	column = &sqltypes.Column{Key: "0004", Name: "last_rows", Type: "float64"}
	columns = append(columns, column)

	return columns, indexNames
}

func initStatsAllBases() error {
	list, err := bm.GetBaseList()
	if err != nil {
		err := fmt.Errorf("failed to get list of base: %v", err)
		return err
	}

	for _, id := range list {
		base, err := bm.GetBase(id, false)
		if err != nil {
			continue
		}

		err = initStats(kvMetaBase, base)
		if err != nil {
			base.Close()
			continue
		}

		base.Close()
	}

	return nil
}

func initStats(kvMetaBase, base *bm.Base) error {
	storage, err := base.Size()
	if err != nil {
		return err
	}

	tables, err := base.GetTables(nil)
	if err != nil {
		return err
	}

	for _, table := range tables {
		sql := fmt.Sprintf("insert into archived_tables_stats (uuid, table_id, table_name, rows, last_rows) values (\"%s\", \"%s\", \"%s\", %d, %d)", base.ID, table.Id, table.Name, table.RowCount, table.RowCount)
		err := executeInsert(kvMetaBase, sql)
		if err != nil {
			return err
		}
	}

	sql := fmt.Sprintf("insert into archived_bases_stats (uuid, storage) values (\"%s\", %d)", base.ID, storage)
	err = executeInsert(kvMetaBase, sql)
	if err != nil {
		return err
	}

	return nil
}

// UpdateBaseStats updates the space statistics of a base and the rowCount statistics of a table.
func UpdateBaseStats(uuid, tableName string) error {
	if uuid == metabaseUUID {
		return nil
	}

	req := &updateStatsRequest{uuid, tableName}

	// Avoid blocking when statsCh is full.
	select {
	case statsCh <- req:
	default:
	}

	return nil
}

// UpdateBaseStatsSync updates the space statistics of a base and the rowCount statistics of a table synchronously.
func UpdateBaseStatsSync(uuid, tableName string) error {
	return updateStats(kvMetaBase, uuid, tableName)
}

func getRowCountWorker() {
	defer func() {
		if err := recover(); err != nil {
			log.Errorf("update base stats task crashed: %v\n%s", err, debug.Stack())
		}
		getRowCountCloser.Done()
	}()

	for {
		select {
		case task, ok := <-bm.GetRowCountChannel:
			if !ok {
				return
			}
			if task == nil {
				continue
			}
			go getRowCount(task)
		case <-getRowCountCloser.HasBeenClosed():
			return
		}
	}
}

func getRowCount(task *bm.GetRowCountTask) {
	result := new(bm.GetRowCountResult)
	if task.BaseId == metabaseUUID {
		task.Result <- result
		return
	}

	sql := fmt.Sprintf("select rows from archived_tables_stats where uuid=\"%s\" and table_id=\"%s\"", task.BaseId, task.TableId)
	rows, err := executeQuery(kvMetaBase, sql)
	if err != nil {
		result.Error = err
		task.Result <- result
		return
	}
	if len(rows) == 0 {
		task.Result <- result
		return
	}
	row := rows[0]
	rowCount, _ := row["rows"].(float64)

	result.RowCount = int64(rowCount)
	task.Result <- result
}

func updateStatsWorker() {
	defer func() {
		if err := recover(); err != nil {
			log.Errorf("update base stats task crashed: %v\n%s", err, debug.Stack())
		}
		updateStatsCloser.Done()
	}()

	var slice []*updateStatsRequest
	ticker := time.NewTicker(10 * time.Second)
	for {
		select {
		case req, ok := <-statsCh:
			if !ok {
				return
			}
			if req == nil {
				continue
			}
			slice = append(slice, req)
		case <-ticker.C:
			updateStatsBatch(slice)
			slice = nil
		case <-updateStatsCloser.HasBeenClosed():
			ticker.Stop()
			return
		}
	}
}

func updateStatsBatch(slice []*updateStatsRequest) {
	updated := make(map[string]struct{})
	for _, req := range slice {
		uuid := req.uuid
		tableName := req.tableName
		if _, ok := updated[uuid+tableName]; ok {
			continue
		}

		err := updateStats(kvMetaBase, uuid, tableName)
		if err != nil {
			log.Errorf("failed to update stats of table %s in base %s: %v", tableName, uuid, err)
		} else {
			updated[uuid+tableName] = struct{}{}
		}
	}
}

// Don't need to update stats when base or table doesn't exist.
// This can happen when running update rows or delete rows operations on a table that's not archived yet.
// The execution engine will call UpdateBaseStats() without checking whether the table is archived or not.
func updateStats(kvMetaBase *bm.Base, uuid, tableName string) error {
	base, err := bm.GetBase(uuid, false)
	if err != nil {
		return nil
	}
	defer base.Close()

	// An emptry table name matches all tables.
	if tableName == "" {
		tables, err := base.GetTables(nil)
		if err != nil {
			return err
		}
		for _, table := range tables {
			err := updateStats(kvMetaBase, uuid, table.Name)
			if err != nil {
				return err
			}
		}
		return nil
	}

	table, err := base.GetTableByName(tableName, false, nil)
	if err != nil {
		return nil
	}

	sql := fmt.Sprintf("select * from archived_bases_stats where uuid=\"%s\"", uuid)
	rows, err := executeQuery(kvMetaBase, sql)
	if err != nil {
		return err
	}

	// When bases_stats does not exist, we need to insert a statistic for the base.
	// Ohterwise the storage of the base will be updated when the column statistics are updated.
	if len(rows) == 0 {
		storage, err := base.Size()
		if err != nil {
			return err
		}
		sql = fmt.Sprintf("insert into archived_bases_stats (uuid, storage) values (\"%s\", %d)", uuid, storage)
		err = executeInsert(kvMetaBase, sql)
		if err != nil {
			return err
		}
	}

	tableStat, err := updateTableStats(kvMetaBase, base.ID, table)
	if err != nil {
		return err
	}

	// If the number of rows in a table changes for more than 10%, we'll update column statistics and update storage statistics for the base.
	if tableStat != nil {
		if math.Abs(float64(tableStat.Rows-tableStat.LastRows)) <= 0.1*float64(tableStat.LastRows) {
			return nil
		}

		table.UpdateStatistics()
		sql := fmt.Sprintf("update archived_tables_stats set last_rows=%d where uuid=\"%s\" and table_id=\"%s\"", int(tableStat.Rows), uuid, tableStat.ID)
		err := executeUpdate(kvMetaBase, sql)
		if err != nil {
			err := fmt.Errorf("updateStats: failed to update last_row of archived_tables_stats: %v", err)
			return err
		}

		storage, err := base.Size()
		if err != nil {
			return err
		}
		sql = fmt.Sprintf("update archived_bases_stats set storage=%d where uuid=\"%s\"", int(storage), uuid)
		err = executeUpdate(kvMetaBase, sql)
		if err != nil {
			err := fmt.Errorf("updateStats: failed to update storage of archived_bases_stats: %v", err)
			return err
		}
	}

	return nil
}

func updateTableStats(kvMetaBase *bm.Base, uuid string, table *bm.Table) (*TableStat, error) {
	sql := fmt.Sprintf("select last_rows from archived_tables_stats where uuid=\"%s\" and table_id=\"%s\"", uuid, table.Id)
	rows, err := executeQuery(kvMetaBase, sql)
	if err != nil {
		return nil, err
	}

	if len(rows) > 0 {
		row := rows[0]
		lastRowCount, _ := row["last_rows"].(float64)
		sql := fmt.Sprintf("update archived_tables_stats set rows=%d, table_name=\"%s\" where uuid=\"%s\" and table_id=\"%s\"", table.RowCount, table.Name, uuid, table.Id)
		err := executeUpdate(kvMetaBase, sql)
		if err != nil {
			return nil, err
		}
		tableStat := &TableStat{ID: table.Id, Name: table.Name, Rows: float64(table.RowCount), LastRows: lastRowCount}
		return tableStat, nil
	}

	// If there are no records in the archived_tables_stats table, we need to first get all rows from the key-value store and then write row count into the archived_tables_stats table.
	err = table.ScanAndUpdateRowCount()
	if err != nil {
		return nil, err
	}

	sql = fmt.Sprintf("insert into archived_tables_stats (uuid, table_id, table_name, rows) values (\"%s\", \"%s\", \"%s\", %d)", uuid, table.Id, table.Name, table.RowCount)
	err = executeInsert(kvMetaBase, sql)
	if err != nil {
		return nil, err
	}

	tableStat := &TableStat{ID: table.Id, Name: table.Name, Rows: float64(table.RowCount), LastRows: 0}

	return tableStat, nil
}

type BaseStat struct {
	ID      string       `json:"id"`
	Tables  []*TableStat `json:"tables,omitempty"`
	Storage float64      `json:"storage"`
	Rows    float64      `json:"rows"`
}

type TableStat struct {
	ID       string  `json:"id"`
	Name     string  `json:"name"`
	Rows     float64 `json:"rows"`
	LastRows float64 `json:"-"`
}

// StatsOneBase returns statistics of a base.
func StatsOneBase(id string) (*BaseStat, error) {
	stat := &BaseStat{ID: id}

	sql := fmt.Sprintf("select storage from archived_bases_stats where uuid=\"%s\"", id)
	rows, err := executeQuery(kvMetaBase, sql)
	if err != nil {
		return nil, err
	}
	if len(rows) > 0 {
		row := rows[0]
		storage, _ := row["storage"].(float64)
		stat.Storage = storage
	}

	sql = fmt.Sprintf("select table_id, table_name, rows from archived_tables_stats where uuid=\"%s\"", id)
	rows, err = executeQuery(kvMetaBase, sql)
	if err != nil {
		return nil, err
	}

	var count float64
	var tableList []*TableStat
	for _, row := range rows {
		tableID, _ := row["table_id"].(string)
		tableName, _ := row["table_name"].(string)
		rowCount, _ := row["rows"].(float64)
		table := &TableStat{ID: tableID, Name: tableName, Rows: rowCount}
		tableList = append(tableList, table)
		count += rowCount
	}
	stat.Rows = count
	stat.Tables = tableList

	return stat, nil
}

type BasesStat struct {
	NumOfBases int     `json:"number_of_bases"`
	Storage    float64 `json:"total_storage"`
	Rows       float64 `json:"total_rows"`
}

// StatsAllBases returns statistics of the archived bases.
func StatsAllBases() (*BasesStat, error) {
	stats := &BasesStat{}

	var storageSize float64
	sql := "select storage from archived_bases_stats"
	rows, err := executeQuery(kvMetaBase, sql)
	if err != nil {
		return nil, err
	}
	numOfBases := 0
	for _, row := range rows {
		storage, _ := row["storage"].(float64)
		storageSize += storage
		numOfBases++
	}
	stats.Storage = storageSize
	stats.NumOfBases = numOfBases

	sql = "select sum(rows) from archived_tables_stats"
	rows, err = executeQuery(kvMetaBase, sql)
	if err != nil {
		return nil, err
	}

	if len(rows) > 0 {
		row := rows[0]
		rowCount, _ := row["SUM(rows)"].(float64)
		stats.Rows = rowCount
	}

	return stats, nil
}

type BaseList struct {
	List []*BaseStat `json:"bases"`
}

// ListBases lists all archived bases in the system.
func ListBases(orderBy string, asc, offset, limit int) (*BaseList, error) {
	descStr := "DESC"
	if asc > 0 {
		descStr = "ASC"
	}

	if limit == 0 {
		limit = 10
	}
	limitStr := fmt.Sprintf("LIMIT %d OFFSET %d", limit, offset)

	var statsList []*BaseStat

	// rowMap is a map form uuid to base stat.
	rowMap := make(map[string]*BaseStat)

	if orderBy == "rows" {
		sql := fmt.Sprintf("select uuid, sum(rows) from archived_tables_stats group by uuid order by sum(rows) %s %s", descStr, limitStr)
		rows, err := executeQuery(kvMetaBase, sql)
		if err != nil {
			return nil, err
		}

		for _, row := range rows {
			uuid, _ := row["uuid"].(string)
			stat := &BaseStat{ID: uuid}
			rowCount, _ := row["SUM(rows)"].(float64)
			stat.Rows = rowCount
			rowMap[uuid] = stat
			statsList = append(statsList, stat)
		}
		if len(rowMap) == 0 {
			return nil, nil
		}

		idList := buildIDList(rowMap)
		sql = fmt.Sprintf("select uuid, storage from archived_bases_stats where uuid in (%s)", idList)
		rows, err = executeQuery(kvMetaBase, sql)
		if err != nil {
			return nil, err
		}
		for _, row := range rows {
			uuid, _ := row["uuid"].(string)
			stat := rowMap[uuid]
			storage, _ := row["storage"].(float64)
			stat.Storage = storage
		}
	} else {
		var sql string
		if orderBy == "storage" {
			sql = fmt.Sprintf("select uuid, storage from archived_bases_stats order by storage %s %s", descStr, limitStr)
		} else {
			sql = fmt.Sprintf("select uuid, storage from archived_bases_stats %s", limitStr)
		}

		rows, err := executeQuery(kvMetaBase, sql)
		if err != nil {
			return nil, err
		}

		for _, row := range rows {
			uuid, _ := row["uuid"].(string)
			stat := &BaseStat{ID: uuid}
			storage, _ := row["storage"].(float64)
			stat.Storage = storage
			rowMap[uuid] = stat
			statsList = append(statsList, stat)
		}

		if len(rowMap) == 0 {
			return nil, nil
		}

		idList := buildIDList(rowMap)
		sql = fmt.Sprintf("select uuid, sum(rows) from archived_tables_stats where uuid in (%s) group by uuid", idList)
		rows, err = executeQuery(kvMetaBase, sql)
		if err != nil {
			return nil, err
		}
		for _, row := range rows {
			uuid, _ := row["uuid"].(string)
			stat := rowMap[uuid]
			rowCount, _ := row["SUM(rows)"].(float64)
			stat.Rows = rowCount
		}
	}

	bases := &BaseList{}
	bases.List = statsList

	return bases, nil
}

func buildIDList(rowMap map[string]*BaseStat) string {
	var idList string
	var i int
	for id := range rowMap {
		if i == 0 {
			idList = fmt.Sprintf("\"%s\"", id)
			i++
			continue
		}
		if i < len(rowMap)-1 {
			idList = fmt.Sprintf("%s, \"%s\"", idList, id)
			i++
			continue
		}
		idList = fmt.Sprintf("%s, \"%s\"", idList, id)
		break
	}

	return idList
}

func RemoveBase(uuid string) error {
	query := fmt.Sprintf("DELETE FROM archived_bases_stats WHERE uuid = %q;", uuid)
	err := executeDelete(kvMetaBase, query)
	if err != nil {
		return fmt.Errorf("failed to delete: %w", err)
	}

	query = fmt.Sprintf("DELETE FROM archived_tables_stats WHERE uuid = %q;", uuid)
	err = executeDelete(kvMetaBase, query)
	if err != nil {
		return fmt.Errorf("failed to delete: %w", err)
	}

	return nil
}
