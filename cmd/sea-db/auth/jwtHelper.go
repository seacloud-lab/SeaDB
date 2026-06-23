package auth

import (
	"errors"
	"fmt"
	"time"

	"github.com/seafileltd/sea-db/utils"

	"github.com/golang-jwt/jwt/v5"
)

var ErrTokenExpired = errors.New("expired token")

const jwtTokenTTL = 72

type TokenVerifier struct {
	key []byte
}

type Claims struct {
	Exp         int64    `json:"exp"`
	BaseID      string   `json:"base_id"`
	UserName    string   `json:"username"`
	Tables      []string `json:"tables"`
	Permissions []string `json:"permissions"`
	jwt.RegisteredClaims
}

func NewTokenVerifier(key string) *TokenVerifier {
	verifier := new(TokenVerifier)
	verifier.key = []byte(key)
	return verifier
}

// return error means token illegal or base id in jwt doesn't match the input base id
func (verifier *TokenVerifier) Verify(tokenString, baseID string) (*utils.UserInfo, error) {
	user := new(utils.UserInfo)

	claims := new(Claims)
	token, err := jwt.ParseWithClaims(tokenString, claims, func(token *jwt.Token) (interface{}, error) {
		return verifier.key, nil
	})
	if err != nil {
		return nil, err
	}

	if !token.Valid {
		return nil, fmt.Errorf("invalid token")
	}

	now := time.Now()
	if claims.Exp <= now.Unix() {
		return nil, ErrTokenExpired
	}

	if baseID != claims.BaseID {
		return user, fmt.Errorf("base id from jwt doesn't match")
	}

	user.BaseID = claims.BaseID
	user.UserName = claims.UserName
	user.Tables = claims.Tables
	user.Permissions = claims.Permissions
	user.IsJWTAuth = true

	return user, nil
}

func GenJWTToken(baseID, username, key string, tables, permissions []string) (string, error) {
	now := time.Now()
	exp := now.Add(time.Hour * jwtTokenTTL)
	jwtToken := jwt.NewWithClaims(jwt.GetSigningMethod("HS256"), &Claims{
		Exp:              exp.Unix(),
		BaseID:           baseID,
		UserName:         username,
		Tables:           tables,
		Permissions:      permissions,
		RegisteredClaims: jwt.RegisteredClaims{},
	})

	token, err := jwtToken.SignedString([]byte(key))
	if err != nil {
		return "", err
	}

	return token, nil
}
