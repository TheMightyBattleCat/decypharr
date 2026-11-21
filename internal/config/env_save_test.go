package config

import (
	stdjson "encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// envOnlyValues are set only through DECYPHARR_* in the tests below; none
// may reach config.json or the bytes OnSaved hands the backup.
var envOnlyValues = []string{"9999", "env-only-arr-key", "env-only-debrid-key", "env-only-nntp-pass", "sonarr-env", "/foo/"}

func setEnvOverrides(t *testing.T) {
	t.Helper()
	t.Setenv("DECYPHARR_SECRET_KEY", "")
	t.Setenv("DECYPHARR_PORT", "9999")
	// setDefaults turns "foo" into "/foo/": the record must follow it.
	t.Setenv("DECYPHARR_URL_BASE", "foo")
	t.Setenv("DECYPHARR_ARRS__0__NAME", "sonarr-env")
	t.Setenv("DECYPHARR_ARRS__0__HOST", "http://sonarr:8989")
	t.Setenv("DECYPHARR_ARRS__0__TOKEN", "env-only-arr-key")
	// setDefaults copies the API key into download_api_keys.
	t.Setenv("DECYPHARR_DEBRIDS__0__NAME", "realdebrid")
	t.Setenv("DECYPHARR_DEBRIDS__0__API_KEY", "env-only-debrid-key")
	t.Setenv("DECYPHARR_USENET__PROVIDERS__0__HOST", "news.example")
	t.Setenv("DECYPHARR_USENET__PROVIDERS__0__PASSWORD", "env-only-nntp-pass")
}

const envTestFile = `{"port":"8282","url_base":"/","usenet":{"providers":[{"host":"news.example","port":563,"username":"u","password":"file-pass","max_connections":10,"ssl":true}]}}`

type savedEnvTestConfig struct {
	Port    string `json:"port"`
	URLBase string `json:"url_base"`
	Arrs    []Arr  `json:"arrs"`
	Debrids []struct {
		Name string `json:"name"`
	} `json:"debrids"`
	Usenet struct {
		Providers []struct {
			Password string `json:"password"`
		} `json:"providers"`
	} `json:"usenet"`
}

func readSavedEnvTestConfig(t *testing.T, data []byte) savedEnvTestConfig {
	t.Helper()
	var saved savedEnvTestConfig
	if err := stdjson.Unmarshal(data, &saved); err != nil {
		t.Fatalf("config.json: %v", err)
	}
	return saved
}

// checkFileValues asserts config.json (and the OnSaved copy) holds the
// file's values and none of the environment's.
func checkFileValues(t *testing.T, step string, data, hooked []byte, wantPort string) {
	t.Helper()
	saved := readSavedEnvTestConfig(t, data)
	if saved.Port != wantPort {
		t.Errorf("%s: config.json port = %q, want %q", step, saved.Port, wantPort)
	}
	if saved.URLBase != "/" {
		t.Errorf("%s: config.json url_base = %q, want the file's \"/\"", step, saved.URLBase)
	}
	if len(saved.Arrs) != 0 {
		t.Errorf("%s: config.json has %d arrs, want none (the only one comes from the environment): %+v", step, len(saved.Arrs), saved.Arrs)
	}
	if len(saved.Debrids) != 0 {
		t.Errorf("%s: config.json has %d debrids, want none", step, len(saved.Debrids))
	}
	if len(saved.Usenet.Providers) != 1 || saved.Usenet.Providers[0].Password != "file-pass" {
		t.Errorf("%s: config.json providers = %+v, want the one with the file's password", step, saved.Usenet.Providers)
	}
	for _, v := range envOnlyValues {
		if v == "9999" && wantPort == "9999" {
			continue
		}
		if strings.Contains(string(data), v) {
			t.Errorf("%s: config.json contains the environment value %q", step, v)
		}
		if strings.Contains(string(hooked), v) {
			t.Errorf("%s: the config history copy (OnSaved) contains the environment value %q", step, v)
		}
	}
	if string(hooked) != string(data) {
		t.Errorf("%s: OnSaved got other bytes than config.json", step)
	}
}

func checkLiveEnvValues(t *testing.T, step, wantPort string) {
	t.Helper()
	c := Get()
	if c.Port != wantPort {
		t.Errorf("%s: running port = %q, want %q", step, c.Port, wantPort)
	}
	if len(c.Arrs) != 1 || c.Arrs[0].Token != "env-only-arr-key" {
		t.Errorf("%s: running arrs = %+v, want the environment's", step, c.Arrs)
	}
	if len(c.Debrids) != 1 || c.Debrids[0].APIKey != "env-only-debrid-key" {
		t.Errorf("%s: running debrids lost the environment's key", step)
	}
	if len(c.Usenet.Providers) != 1 || c.Usenet.Providers[0].Password != "env-only-nntp-pass" {
		t.Errorf("%s: running provider password is not the environment's", step)
	}
	if !strings.Contains(c.URLBase, "foo") {
		t.Errorf("%s: running url_base = %q, want the environment's", step, c.URLBase)
	}
}

// A settings save writes config.json's own values, not the DECYPHARR_*
// overrides (port, Arr API key, debrid key, news-server password), on the
// first save and every later one; the running config keeps the overrides.
// A save that changes an overridden field writes the new value, and it
// stays written.
func TestSettingsSaveLeavesEnvOverridesOutOfConfigJSON(t *testing.T) {
	setEnvOverrides(t)
	Reset()
	t.Cleanup(Reset)
	dir := t.TempDir()
	SetConfigPath(dir)
	path := filepath.Join(dir, "config.json")
	if err := os.WriteFile(path, []byte(envTestFile), 0600); err != nil {
		t.Fatal(err)
	}
	var hooked []byte
	previousHook := OnSaved
	OnSaved = func(data []byte) { hooked = append([]byte(nil), data...) }
	t.Cleanup(func() { OnSaved = previousHook })

	if Get().Port != "9999" {
		t.Fatal("environment override not applied")
	}
	first, _ := os.ReadFile(path)
	if strings.Contains(string(first), "9999") || strings.Contains(string(first), "env-only") {
		t.Fatal("control: the first-load save already wrote environment values")
	}
	checkLiveEnvValues(t, "after load", "9999")

	// checkRestart: a save of a hot field must not ask for a restart. The
	// first save is left out: its defaults turn the overridden url_base
	// "foo" into "/foo/" in the running config, as before.
	save := func(step string, checkRestart bool, edit func(*Config)) []byte {
		t.Helper()
		hooked = nil
		before := Get()
		updated, err := Update(func(c *Config) error { edit(c); return nil })
		if err != nil {
			t.Fatalf("%s: %v", step, err)
		}
		if checkRestart && before.RequiresRestart(updated) {
			t.Errorf("%s: the save asks for a restart", step)
		}
		data, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		return data
	}

	data := save("unrelated save", false, func(c *Config) { c.AppURL = "http://app.example/1" })
	checkFileValues(t, "unrelated save", data, hooked, "8282")
	if !strings.Contains(string(data), "http://app.example/1") {
		t.Error("unrelated save: the edited app_url was not written")
	}
	checkLiveEnvValues(t, "unrelated save", "9999")

	// The first save normalized the overrides (url_base "/foo/", debrid
	// download keys); a second save must still leave them out.
	data = save("second unrelated save", true, func(c *Config) { c.AppURL = "http://app.example/2" })
	checkFileValues(t, "second unrelated save", data, hooked, "8282")
	checkLiveEnvValues(t, "second unrelated save", "9999")

	// The user changes an overridden field: that value is saved.
	data = save("port edit", false, func(c *Config) { c.Port = "7000" })
	checkFileValues(t, "port edit", data, hooked, "7000")
	checkLiveEnvValues(t, "port edit", "7000")

	// And it stays saved: the edited port is no longer an override.
	data = save("save after the port edit", true, func(c *Config) { c.AppURL = "http://app.example/3" })
	checkFileValues(t, "save after the port edit", data, hooked, "7000")
	checkLiveEnvValues(t, "save after the port edit", "7000")
}

// A callback that replaces the whole config (the settings handler decodes
// the form into a new value) keeps the overrides out too.
func TestSettingsSaveThatReplacesTheConfigLeavesEnvOverridesOut(t *testing.T) {
	setEnvOverrides(t)
	Reset()
	t.Cleanup(Reset)
	dir := t.TempDir()
	SetConfigPath(dir)
	path := filepath.Join(dir, "config.json")
	if err := os.WriteFile(path, []byte(envTestFile), 0600); err != nil {
		t.Fatal(err)
	}
	Get()
	var hooked []byte
	previousHook := OnSaved
	OnSaved = func(data []byte) { hooked = append([]byte(nil), data...) }
	t.Cleanup(func() { OnSaved = previousHook })

	if _, err := Update(func(c *Config) error {
		data, err := stdjson.Marshal(c)
		if err != nil {
			return err
		}
		var replaced Config
		if err := stdjson.Unmarshal(data, &replaced); err != nil {
			return err
		}
		replaced.Auth = c.GetAuth()
		replaced.LogLevel = "debug"
		*c = replaced
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	data, _ := os.ReadFile(path)
	checkFileValues(t, "replacing save", data, hooked, "8282")
	checkLiveEnvValues(t, "replacing save", "9999")
}
