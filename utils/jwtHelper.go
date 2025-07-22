package utils

import (
	"errors"
	"fmt"
	"time"

	"github.com/golang-jwt/jwt/v5"
)

var ErrTokenExpired = errors.New("expired token")

type Claims struct {
	Exp        int64    `json:"exp"`
	DtableUUID string   `json:"base_id"`
	UserName   string   `json:"username"`
	AppName    string   `json:"app_name"`
	IsDBAdmin  bool     `json:"is_db_admin"`
	From       string   `json:"from"`
	Token      string   `json:"token"`
	BaseIDs    []string `json:"base_ids"`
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
		DtableUUID:       uuid,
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
	UserName   string
	IsDBAdmin  bool
	DtableUUID string
	From       string
	BaseIDs    []string
	AppName    string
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
	if user.UserName == "" {
		user.UserName = claims.AppName
	}

	if uuid != "" && uuid != claims.DtableUUID {
		return user, fmt.Errorf("dtable id from jwt doesn't match base id")
	}
	return user, nil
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
	if user.UserName == "" {
		user.UserName = claims.AppName
	}
	return user, nil
}
