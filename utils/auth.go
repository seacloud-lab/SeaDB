package utils

type UserInfo struct {
	IsDBAdmin bool
	UserName  string
	Roles     []string
	BaseID    string
	BaseIDs   []string
	From      string
}

type requestUser int

const UserInfoKey = requestUser(1)
