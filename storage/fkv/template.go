package fkv

import (
	"fmt"

	"github.com/apple/foundationdb/bindings/go/src/fdb"
	"github.com/bytedance/sonic"
)

type TemplateInfo struct {
	TemplateBaseID  string `json:"template_base_id"`
	TemplateName    string `json:"template_name"`
	TemplateVersion int64  `json:"template_version"`
	IsTemplate      bool   `json:"is_template"`
}

func (fkv *FKV) GetTemplateInfo() *TemplateInfo {
	return fkv.info.TplInfo
}

func (fkv *FKV) BumpTemplateVersion() error {
	if fkv.info.TplInfo == nil {
		return nil
	}

	wtx, err := fkv.NewWTX()
	if err != nil {
		return err
	}
	defer wtx.Close()

	fkv.info.TplInfo.TemplateVersion++

	val, err := sonic.Marshal(fkv.info)
	if err != nil {
		fkv.info.TplInfo.TemplateVersion--
		return fmt.Errorf("failed to marshal base info: %w", err)
	}

	wtx.set(fdb.Key(makeBaseInfoKey(fkv.baseID)), val)
	err = wtx.rawTx.Commit().Get()
	if err != nil {
		fkv.info.TplInfo.TemplateVersion--
		return err
	}

	return nil
}

func (fkv *FKV) SetTemplateVersion(version int64) error {
	if fkv.info.TplInfo == nil {
		return nil
	}

	wtx, err := fkv.NewWTX()
	if err != nil {
		return err
	}
	defer wtx.Close()

	oldVersion := fkv.info.TplInfo.TemplateVersion
	fkv.info.TplInfo.TemplateVersion = version

	val, err := sonic.Marshal(fkv.info)
	if err != nil {
		fkv.info.TplInfo.TemplateVersion = oldVersion
		return fmt.Errorf("failed to marshal base info: %w", err)
	}

	wtx.set(fdb.Key(makeBaseInfoKey(fkv.baseID)), val)
	err = wtx.rawTx.Commit().Get()
	if err != nil {
		fkv.info.TplInfo.TemplateVersion = oldVersion
		return err
	}

	return nil
}
