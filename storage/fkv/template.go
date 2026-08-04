package fkv

import (
	"fmt"

	"github.com/apple/foundationdb/bindings/go/src/fdb"
	"github.com/bytedance/sonic"
)

type TemplateInfo struct {
	// TemplateBaseID identifies the source template base for a bound base.
	// It is empty on a template base itself.
	TemplateBaseID string `json:"template_base_id"`
	// TemplateName is the template name. It is stored on both template bases and
	// bound bases for identification, but only the template base owns the name.
	TemplateName string `json:"template_name"`
	// TemplateVersion is incremented when template-base metadata changes. A
	// bound base stores the version of metadata and indexes it has applied.
	TemplateVersion int64 `json:"template_version"`
	// IsTemplate is true only for a template base. Bound bases reference a
	// template base through TemplateBaseID and leave this false.
	IsTemplate bool `json:"is_template"`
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
