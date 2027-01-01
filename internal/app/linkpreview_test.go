package app_test

import (
	"testing"

	"github.com/fazer-ai/whatsapp-connector/internal/app"
)

func TestLinkPreviewIsOnUnlessTurnedOff(t *testing.T) {
	t.Setenv("WAC_INSTANCE", "inst-a")
	for raw, want := range map[string]bool{"": true, "true": true, "false": false, "0": false} {
		t.Setenv("WAC_LINK_PREVIEW", raw)
		cfg, err := app.LoadConfig("host")
		if err != nil {
			t.Fatalf("WAC_LINK_PREVIEW=%q: %v", raw, err)
		}
		if cfg.LinkPreview != want {
			t.Errorf("WAC_LINK_PREVIEW=%q read as %v", raw, cfg.LinkPreview)
		}
	}
	t.Setenv("WAC_LINK_PREVIEW", "sim")
	if _, err := app.LoadConfig("host"); err == nil {
		t.Error("WAC_LINK_PREVIEW=sim was accepted")
	}
}
