package utils

import (
	"context"
	"database/sql"
	"fmt"
	"time"

	_ "github.com/go-sql-driver/mysql"
)

func OpenMysql(user, pwd, host string, port int, dbName string) (*sql.DB, error) {
	timeout := "?readTimeout=60s" + "&writeTimeout=60s"
	dsn := fmt.Sprintf(
		"%s:%s@tcp(%s:%d)/%s%s",
		user,
		pwd,
		host,
		port,
		dbName,
		timeout,
	)

	db, err := sql.Open("mysql", dsn)
	if err != nil {
		return nil, fmt.Errorf("failed to open database: %w", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second*3)
	defer cancel()
	err = db.PingContext(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to connect to database: %w", err)
	}
	db.SetConnMaxLifetime(5 * time.Minute)
	db.SetMaxOpenConns(8)
	db.SetMaxIdleConns(8)
	return db, nil
}
