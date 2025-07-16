package utils

import (
	"errors"
	"fmt"
	"time"

	"github.com/golang-jwt/jwt/v5"
)

var ErrTokenExpired = errors.New("expired token")

type Claims struct {
	Exp               int64            `json:"exp"`
	DtableUUID        string           `json:"dtable_uuid"`
	UserName          string           `json:"username"`
	AppName           string           `json:"app_name"`
	IsDBAdmin         bool             `json:"is_db_admin"`
	From              string           `json:"from"`
	Permission        string           `json:"permission"`
	TableId           string           `json:"table_id"`
	ViewId            string           `json:"view_id"`
	Token             string           `json:"token"`
	Internal          bool             `json:"is_internal"`
	BaseIDs           []string         `json:"base_ids"`
	OwnerId           string           `json:"owner_id"`
	OrgId             int              `json:"org_id"`
	UserDepartmentMap map[string][]int `json:"user_department_ids_map"`
	jwt.RegisteredClaims
}

// CreateInternalToken
// create an internal jwt token by old one, copy all claims
func CreateInternalToken(tokenStr, newDtableUUID, key string) (string, error) {
	return CreateInternalTokenWithKey(tokenStr, newDtableUUID, key, true)
}

func CreateInternalTokenWithKey(tokenStr, newDtableUUID, key string, refreshExp bool) (string, error) {
	claims := new(Claims)
	token, err := jwt.ParseWithClaims(tokenStr, claims, func(token *jwt.Token) (interface{}, error) {
		return []byte(key), nil
	})
	if err != nil {
		return "", err
	}
	if !token.Valid {
		return "", fmt.Errorf("invalid token")
	}
	if refreshExp {
		// The expiration time for old claims is set to just 1 minute, which could
		// disrupt long-running tasks in the workers.
		claims.Exp = time.Now().Add(5 * time.Minute).Unix()
	}
	claims.Internal = true
	if newDtableUUID != "" {
		claims.DtableUUID = newDtableUUID
	}
	newToken := jwt.NewWithClaims(jwt.SigningMethodHS256, claims)
	ss, err := newToken.SignedString([]byte(key))
	return ss, err
}

func NewDtableServerJWT(uuid string, key string) (string, error) {
	now := time.Now()
	exp := now.Add(time.Minute * 5)
	jwtToken := jwt.NewWithClaims(jwt.GetSigningMethod("HS256"), &Claims{
		Exp:              exp.Unix(),
		UserName:         "admin@seafile.com",
		Permission:       "rw",
		DtableUUID:       uuid,
		Internal:         true,
		RegisteredClaims: jwt.RegisteredClaims{},
	})

	token, err := jwtToken.SignedString([]byte(key))
	if err != nil {
		return "", err
	}

	return token, nil
}

type TokenVerifier struct {
	key []byte
}

type UserInfo struct {
	UserName          string
	UserDepartmentMap map[string][]int
	IsDBAdmin         bool
	DtableUUID        string
	From              string
	BaseIDs           []string
	AppName           string
	ReadWrite         bool
	Permission        string
	OwnerId           string
}

type requestUser int

const UserInfoKey = requestUser(1)

func NewTokenVerifier(key string) *TokenVerifier {
	verifier := new(TokenVerifier)
	verifier.key = []byte(key)
	return verifier
}

// if uuid is empty, just check token
// return error means token illegal or dtable id in jwt doesn't match the input uuid
func (verifier *TokenVerifier) Verify(tokenString, uuid string) (*UserInfo, error) {
	user := &UserInfo{}

	claims := new(Claims)
	token, err := jwt.ParseWithClaims(tokenString, claims, func(token *jwt.Token) (interface{}, error) {
		return verifier.key, nil
	})
	if err != nil {
		return user, err
	}

	if !token.Valid {
		return user, fmt.Errorf("invalid token")
	}

	now := time.Now()
	if claims.Exp <= now.Unix() {
		return user, ErrTokenExpired
	}

	user.UserName = claims.UserName
	user.IsDBAdmin = claims.IsDBAdmin
	user.DtableUUID = claims.DtableUUID
	user.From = claims.From
	user.BaseIDs = claims.BaseIDs
	user.AppName = claims.AppName
	user.UserDepartmentMap = claims.UserDepartmentMap
	user.ReadWrite = checkReadWrite(claims)
	user.Permission = claims.Permission
	if user.UserName == "" {
		user.UserName = claims.AppName
	}
	user.OwnerId = claims.OwnerId

	if uuid != "" && uuid != claims.DtableUUID {
		return user, fmt.Errorf("dtable id from jwt doesn't match base id")
	}
	// check read write permission.
	if claims.Permission == "rw" || claims.Permission == "r" {
		if claims.TableId != "" {
			return user, fmt.Errorf("invalid token")
		}
	} else {
		return user, fmt.Errorf("invalid token")
	}
	return user, nil
}

func checkReadWrite(c *Claims) bool {
	if c.TableId != "" {
		return false
	}
	return c.Permission == "rw"
}

func (verifier *TokenVerifier) ParseTeamInfo(tokenString string) (string, int, error) {
	claims := new(Claims)
	token, err := jwt.ParseWithClaims(tokenString, claims, func(token *jwt.Token) (interface{}, error) {
		return verifier.key, nil
	})
	if err != nil {
		return "", 0, err
	}

	if !token.Valid {
		return "", 0, fmt.Errorf("invalid token")
	}

	now := time.Now()
	if claims.Exp <= now.Unix() {
		return "", 0, fmt.Errorf("expired token")
	}
	return claims.OwnerId, claims.OrgId, nil
}

func GetUserIdFromJwt(token string, key string) string {
	claims := new(Claims)
	_, err := jwt.ParseWithClaims(token, claims, func(token *jwt.Token) (interface{}, error) {
		return []byte(key), nil
	})
	if err != nil {
		return ""
	}
	return claims.UserName
}

func GetUserInfoFromJwt(token string, key string) (*UserInfo, error) {
	claims := new(Claims)
	_, err := jwt.ParseWithClaims(token, claims, func(token *jwt.Token) (interface{}, error) {
		return []byte(key), nil
	})
	if err != nil {
		return nil, err
	}
	user := &UserInfo{}
	user.UserName = claims.UserName
	user.IsDBAdmin = claims.IsDBAdmin
	user.DtableUUID = claims.DtableUUID
	user.From = claims.From
	user.BaseIDs = claims.BaseIDs
	user.UserDepartmentMap = claims.UserDepartmentMap
	if user.UserName == "" {
		user.UserName = claims.AppName
	}
	user.Permission = claims.Permission
	user.OwnerId = claims.OwnerId
	return user, nil
}
