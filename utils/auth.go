package utils

import (
	"regexp"
	"strings"
)

const (
	PermRead  = "read"
	PermWrite = "write"
	PermAll   = "all"
)

type UserInfo struct {
	IsDBAdmin bool
	IsJWTAuth bool
	UserName  string
	Roles     []string
	BaseID    string
	BaseIDs   []string
	From      string

	Tables      []string
	Permissions []string
}

type requestUser int

const UserInfoKey = requestUser(1)

func (user *UserInfo) CanWriteTable(tableName string) bool {
	if !user.IsJWTAuth {
		return true
	}

	if !user.matchTable(tableName) {
		return false
	}

	for _, perm := range user.Permissions {
		if perm == PermWrite || perm == PermAll {
			return true
		}
	}

	return false
}

func (user *UserInfo) CanReadTable(tableName string) bool {
	if !user.IsJWTAuth {
		return true
	}

	if !user.matchTable(tableName) {
		return false
	}

	for _, perm := range user.Permissions {
		if perm == PermRead || perm == PermAll {
			return true
		}
	}

	return false
}

func (user *UserInfo) matchTable(tableName string) bool {
	for _, name := range user.Tables {
		if matchString(name, tableName) {
			return true
		}
	}

	return false
}

func matchString(pattern, s string) bool {
	rePattern := "^" + strings.ReplaceAll(regexp.QuoteMeta(pattern), "\\*", ".*") + "$"
	return regexp.MustCompile(rePattern).MatchString(s)
}
