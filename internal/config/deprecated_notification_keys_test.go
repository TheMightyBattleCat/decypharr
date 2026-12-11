package config

import (
	"os"
	"strings"
	"testing"
)

// A notification URL cleared after the old discord_webhook_url or callback_url
// key has been migrated stays cleared, and notifications stay off: the save
// writes no old key to copy it back from.
func TestDeprecatedNotificationKeysNotReappliedOnSave(t *testing.T) {
	for name, keys := range map[string]string{
		"webhook":  `"discord_webhook_url":"http://127.0.0.1:9/old"`,
		"callback": `"callback_url":"http://127.0.0.1:9/old"`,
		// The newer key wins, so the old one is never copied while it is set.
		"webhook beside new key": `"discord_webhook_url":"http://127.0.0.1:9/old",` +
			`"notifications":{"webhook_url":"http://127.0.0.1:9/new"}`,
		"callback beside new key": `"callback_url":"http://127.0.0.1:9/old",` +
			`"notifications":{"callback_url":"http://127.0.0.1:9/new"}`,
	} {
		t.Run(name, func(t *testing.T) {
			path := writeDeprecatedConfig(t, `{"session_secret":"s","strm":{"secret":"x"},`+keys+`}`)

			c := loadDeprecatedConfig(t)
			if !c.Notifications.Enabled || !c.Notifications.hasURL() {
				t.Fatalf("migrated: enabled=%v webhook_url=%q callback_url=%q",
					c.Notifications.Enabled, c.Notifications.WebhookURL, c.Notifications.CallbackURL)
			}
			c.Notifications.Enabled = false
			c.Notifications.WebhookURL, c.Notifications.CallbackURL = "", ""
			if err := c.Save(); err != nil {
				t.Fatal(err)
			}

			check := func(when string, c *Config) {
				t.Helper()
				if c.Notifications.Enabled || c.Notifications.hasURL() {
					t.Errorf("%s: enabled=%v webhook_url=%q callback_url=%q, want off with no URL", when,
						c.Notifications.Enabled, c.Notifications.WebhookURL, c.Notifications.CallbackURL)
				}
			}
			check("after save", c)

			written, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			if strings.Contains(string(written), "/old") || strings.Contains(string(written), "discord_webhook_url") {
				t.Errorf("the save wrote the old key back:\n%s", written)
			}
			check("after reload", loadDeprecatedConfig(t))
		})
	}
}
