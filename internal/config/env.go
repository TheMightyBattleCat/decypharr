package config

import (
	"bytes"
	stdjson "encoding/json"
	"fmt"
	"os"
	"reflect"
	"slices"
	"strconv"
	"strings"

	json "github.com/bytedance/sonic"
)

func getEnv(key string) string {
	return os.Getenv("DECYPHARR_" + key)
}

func parseBool(val string) bool {
	return val == "true" || val == "1" || val == "yes"
}

// applyEnvOverrides applies environment variable overrides with DECYPHARR_ prefix
// Environment variables use __ (double underscore) for nested fields and array indices
// Examples:
//
//	DECYPHARR_PORT=9090
//	DECYPHARR_DOWNLOAD_FOLDER=/downloads
//	DECYPHARR_DEBRIDS__0__NAME=realdebrid
//	DECYPHARR_DEBRIDS__0__API_KEY=abc123
//
// The values set are recorded (see envOverrides) so that Save leaves them out
// of config.json.
func (c *Config) applyEnvOverrides() {
	before, err := configTree(c)
	c.applyEnvValues()
	if err != nil {
		return
	}
	if after, err := configTree(c); err == nil {
		c.env = diffEnv(before, after)
	}
}

func (c *Config) applyEnvValues() {
	// Root level fields
	if val := getEnv("PORT"); val != "" {
		c.Port = val
	}
	if val := getEnv("BIND_ADDRESS"); val != "" {
		c.BindAddress = val
	}
	if val := getEnv("URL_BASE"); val != "" {
		c.URLBase = val
	}
	if val := getEnv("LOG_LEVEL"); val != "" {
		c.LogLevel = val
	}
	if val := getEnv("LOG_FILE_LEVEL"); val != "" {
		c.LogFileLevel = val
	}
	if val := getEnv("LOG_COLOR"); val != "" {
		c.LogColor = val
	}
	if val := getEnv("USE_AUTH"); val != "" {
		c.UseAuth = parseBool(val)
	}

	// Manager settings
	if val := getEnv("DOWNLOAD_FOLDER"); val != "" {
		c.DownloadFolder = val
	}
	if val := getEnv("REFRESH_INTERVAL"); val != "" {
		c.RefreshInterval = val
	}
	if val := getEnv("MAX_ACTIVE_DOWNLOADS"); val != "" {
		if v, err := strconv.Atoi(val); err == nil {
			c.MaxActiveDownloads = v
		}
	}
	if val := getEnv("SKIP_PRE_CACHE"); val != "" {
		c.SkipPreCache = parseBool(val)
	}
	if val := getEnv("ALWAYS_RM_TRACKER_URLS"); val != "" {
		c.AlwaysRmTrackerUrls = parseBool(val)
	}
	if val := getEnv("MIN_FILE_SIZE"); val != "" {
		c.MinFileSize = val
	}
	if val := getEnv("MAX_FILE_SIZE"); val != "" {
		c.MaxFileSize = val
	}
	if val := getEnv("REMOVE_STALLED_AFTER"); val != "" {
		c.RemoveStalledAfter = val
	}
	if val := getEnv("ENABLE_WEBDAV_AUTH"); val != "" {
		c.EnableWebdavAuth = parseBool(val)
	}
	if val := getEnv("RETRIES"); val != "" {
		if v, err := strconv.Atoi(val); err == nil {
			c.Retries = v
		}
	}

	if val := getEnv("SKIP_AUTO_MOVE"); val != "" {
		c.SkipAutoMove = parseBool(val)
	}
	// Manager categories array
	for i := range 100 { // Support up to 100 categories
		key := fmt.Sprintf("CATEGORIES__%d", i)
		if val := getEnv(key); val != "" {
			if i >= len(c.Categories) {
				c.Categories = append(c.Categories, make([]string, i-len(c.Categories)+1)...)
			}
			c.Categories[i] = val
		} else {
			break
		}
	}
	// Manager allowed extensions array
	for i := range 100 {
		key := fmt.Sprintf("ALLOWED_FILE_TYPES__%d", i)
		if val := getEnv(key); val != "" {
			if i >= len(c.AllowedExt) {
				c.AllowedExt = append(c.AllowedExt, make([]string, i-len(c.AllowedExt)+1)...)
			}
			c.AllowedExt[i] = val
		} else {
			break
		}
	}

	if nzbUserAgent := getEnv("NZB_USER_AGENT"); nzbUserAgent != "" {
		c.NZBUserAgent = nzbUserAgent
	}

	c.applyMountEnvVars()

	c.applyNFSEnvVars()

	c.applySMBEnvVars()

	c.applyShareCacheEnvVars()

	c.applyDebridEnvVars()

	c.applyUsenetEnvVars()

	c.applyHearsayEnvVars()

	// Arr applications array
	for i := range 20 { // Support up to 20 arr applications
		prefix := fmt.Sprintf("ARRS__%d__", i)
		if val := getEnv(prefix + "NAME"); val != "" {
			// Ensure array is large enough
			if i >= len(c.Arrs) {
				c.Arrs = append(c.Arrs, make([]Arr, i-len(c.Arrs)+1)...)
			}
			c.Arrs[i].Name = val

			// Set other arr fields
			if host := getEnv(prefix + "HOST"); host != "" {
				c.Arrs[i].Host = host
			}
			if token := getEnv(prefix + "TOKEN"); token != "" {
				c.Arrs[i].Token = token
			}
		}
	}

}

func (c *Config) applyNFSEnvVars() {
	if val := getEnv("NFS__ENABLED"); val != "" {
		c.NFS.Enabled = parseBool(val)
	}
	if val := getEnv("NFS__BIND_ADDRESS"); val != "" {
		c.NFS.BindAddress = val
	}
	if val := getEnv("NFS__PORT"); val != "" {
		if v, err := strconv.ParseUint(val, 10, 16); err == nil {
			c.NFS.Port = uint16(v)
		}
	}
	if val := getEnv("NFS__ALLOWED_NETWORKS"); val != "" {
		c.NFS.AllowedNetworks = strings.FieldsFunc(val, func(r rune) bool {
			return r == ',' || r == ' ' || r == '\n'
		})
	}
	c.setNFSDefaults()
}

func (c *Config) applySMBEnvVars() {
	if val := getEnv("SMB__ENABLED"); val != "" {
		c.SMB.Enabled = parseBool(val)
	}
	if val := getEnv("SMB__BIND_ADDRESS"); val != "" {
		c.SMB.BindAddress = val
	}
	if val := getEnv("SMB__PORT"); val != "" {
		if v, err := strconv.ParseUint(val, 10, 16); err == nil {
			c.SMB.Port = uint16(v)
		}
	}
	if val := getEnv("SMB__SHARE_NAME"); val != "" {
		c.SMB.ShareName = val
	}
	if val := getEnv("SMB__USERNAME"); val != "" {
		c.SMB.Username = val
	}
	if val := getEnv("SMB__PASSWORD"); val != "" {
		c.SMB.Password = val
	}
	if val := getEnv("SMB__REQUIRE_SIGNING"); val != "" {
		c.SMB.RequireSigning = parseBool(val)
	}
	if val := getEnv("SMB__ALLOWED_NETWORKS"); val != "" {
		c.SMB.AllowedNetworks = strings.FieldsFunc(val, func(r rune) bool {
			return r == ',' || r == ' ' || r == '\n'
		})
	}
	c.setSMBDefaults()
}

func (c *Config) applyShareCacheEnvVars() {
	if val := getEnv("SHARE_CACHE__ENABLED"); val != "" {
		enabled := parseBool(val)
		c.ShareCache.Enabled = &enabled
	}
	if val := getEnv("SHARE_CACHE__DIR"); val != "" {
		c.ShareCache.Dir = val
	}
	if val := getEnv("SHARE_CACHE__MAX_SIZE"); val != "" {
		c.ShareCache.MaxSize = val
	}
	if val := getEnv("SHARE_CACHE__MAX_AGE"); val != "" {
		c.ShareCache.MaxAge = val
	}
	if val := getEnv("SHARE_CACHE__CHUNK_SIZE"); val != "" {
		c.ShareCache.ChunkSize = val
	}
	if val := getEnv("SHARE_CACHE__READ_AHEAD"); val != "" {
		c.ShareCache.ReadAhead = val
	}
	c.setShareCacheDefaults()
}

// envOverrides records where the environment's values differ from the
// config.json ones, as paths in config.json's JSON tree, so that Save can
// write the file's values in their place. Copied by Clone, never marshalled.
//
// A value the caller changed (it no longer equals the environment's) is
// saved as changed, and from then on is no longer an override. Paths go by
// array index, so deleting or reordering list items (Arrs, providers) above
// an overridden one makes its fields count as changed.
type envOverrides struct {
	fields []envField
	arrays []envArray
	// carried tells Update to keep this record, made by CarryEnvOverrides.
	carried bool
}

// envField is one value the environment set. inFile is false when the file
// has no such key or list item.
type envField struct {
	path   []any // string keys and int indexes
	file   any
	inFile bool
	env    any
}

// envArray is a list the environment made longer than the file's fileLen
// items (file and inFile: the list as the file has it).
type envArray struct {
	path    []any
	fileLen int
	file    any
	inFile  bool
}

// envRemoved marks a key or list item that the file does not have.
type envRemoved struct{}

func (e envOverrides) empty() bool { return len(e.fields) == 0 && len(e.arrays) == 0 }

// clone copies the lists; their values are never changed in place.
func (e envOverrides) clone() envOverrides {
	return envOverrides{fields: slices.Clone(e.fields), arrays: slices.Clone(e.arrays)}
}

// configTree is c as config.json's JSON tree; numbers stay json.Number so
// they compare and re-encode exactly.
func configTree(c *Config) (any, error) {
	data, err := json.Marshal(c)
	if err != nil {
		return nil, err
	}
	dec := stdjson.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	var tree any
	if err := dec.Decode(&tree); err != nil {
		return nil, err
	}
	return tree, nil
}

// diffEnv records every value in env that file does not have.
func diffEnv(file, env any) envOverrides {
	var d envOverrides
	d.walk(nil, file, true, env)
	return d
}

func (d *envOverrides) walk(path []any, file any, inFile bool, env any) {
	switch ev := env.(type) {
	case map[string]any:
		fm, isMap := file.(map[string]any)
		if inFile && !isMap {
			break // a null or other value in the file: record the whole value
		}
		for k, v := range ev {
			fv, has := fm[k]
			d.walk(append(slices.Clone(path), k), fv, has, v)
		}
		return
	case []any:
		fa, isArr := file.([]any)
		if inFile && !isArr && file != nil {
			break
		}
		if len(ev) == 0 || len(ev) < len(fa) {
			break
		}
		for i, v := range ev {
			if i < len(fa) {
				d.walk(append(slices.Clone(path), i), fa[i], true, v)
			} else {
				d.walk(append(slices.Clone(path), i), nil, false, v)
			}
		}
		if len(ev) > len(fa) {
			d.arrays = append(d.arrays, envArray{path: path, fileLen: len(fa), file: file, inFile: inFile})
		}
		return
	}
	if !inFile || !reflect.DeepEqual(file, env) {
		d.fields = append(d.fields, envField{path: path, file: file, inFile: inFile, env: env})
	}
}

// restore puts the file's values back into tree wherever tree still holds
// the environment's value, and drops list items only the environment added
// once nothing in them was changed.
func (d envOverrides) restore(tree any) any {
	for _, f := range d.fields {
		cur, ok := treeGet(tree, f.path)
		if !ok || !reflect.DeepEqual(cur, f.env) {
			continue // changed by the caller: saved as changed
		}
		if f.inFile {
			treeSet(tree, f.path, f.file)
		} else {
			treeSet(tree, f.path, envRemoved{})
		}
	}
	arrays := slices.Clone(d.arrays)
	slices.SortStableFunc(arrays, func(a, b envArray) int { return len(b.path) - len(a.path) })
	for _, a := range arrays {
		cur, ok := treeGet(tree, a.path)
		items, isArr := cur.([]any)
		if !ok || !isArr {
			continue
		}
		n := len(items)
		for n > a.fileLen && isEnvRemoved(items[n-1]) {
			n--
		}
		switch {
		case n == 0 && a.fileLen == 0 && a.inFile:
			treeSet(tree, a.path, a.file)
		case n == 0 && a.fileLen == 0:
			treeSet(tree, a.path, envRemoved{})
		default:
			treeSet(tree, a.path, items[:n])
		}
	}
	return dropEnvRemoved(tree)
}

// isEnvRemoved: removed, or an object with nothing but removed values left.
func isEnvRemoved(v any) bool {
	switch x := v.(type) {
	case envRemoved:
		return true
	case map[string]any:
		for _, item := range x {
			if !isEnvRemoved(item) {
				return false
			}
		}
		return true
	}
	return false
}

func dropEnvRemoved(v any) any {
	switch x := v.(type) {
	case map[string]any:
		for k, item := range x {
			if _, gone := item.(envRemoved); gone {
				delete(x, k)
				continue
			}
			x[k] = dropEnvRemoved(item)
		}
	case []any:
		for i, item := range x {
			if _, gone := item.(envRemoved); gone {
				x[i] = nil
				continue
			}
			x[i] = dropEnvRemoved(item)
		}
	}
	return v
}

func treeGet(tree any, path []any) (any, bool) {
	cur := tree
	for _, step := range path {
		switch key := step.(type) {
		case string:
			m, ok := cur.(map[string]any)
			if !ok {
				return nil, false
			}
			if cur, ok = m[key]; !ok {
				return nil, false
			}
		case int:
			a, ok := cur.([]any)
			if !ok || key >= len(a) {
				return nil, false
			}
			cur = a[key]
		}
	}
	return cur, true
}

// treeSet replaces the value at path, which treeGet found.
func treeSet(tree any, path []any, v any) {
	if len(path) == 0 {
		return
	}
	parent, ok := treeGet(tree, path[:len(path)-1])
	if !ok {
		return
	}
	switch key := path[len(path)-1].(type) {
	case string:
		if m, ok := parent.(map[string]any); ok {
			m[key] = v
		}
	case int:
		if a, ok := parent.([]any); ok && key < len(a) {
			a[key] = v
		}
	}
}

// withoutEnv is a copy of c with config.json's values where the environment
// set its own and c still holds them.
func (c *Config) withoutEnv() (*Config, error) {
	tree, err := configTree(c)
	if err != nil {
		return nil, err
	}
	data, err := stdjson.Marshal(c.env.restore(tree))
	if err != nil {
		return nil, err
	}
	var file Config
	if err := json.Unmarshal(data, &file); err != nil {
		return nil, err
	}
	return &file, nil
}

// CarryEnvOverrides keeps running's environment overrides in force on c, a
// config holding config.json's values such as a stored settings version: the
// overridden fields take running's values, and c's own are recorded as the
// file values that Save writes. Auth is left as c has it.
func (c *Config) CarryEnvOverrides(running *Config) error {
	if running.env.empty() {
		return nil
	}
	file, err := configTree(c)
	if err != nil {
		return err
	}
	live, err := configTree(c)
	if err != nil {
		return err
	}
	run, err := configTree(running)
	if err != nil {
		return err
	}
	for _, f := range running.env.fields {
		path := f.path
		// A list item c does not have is taken whole, so that it is not
		// left with only its overridden fields (an Arr without a name).
		for i, step := range path {
			if _, isIndex := step.(int); !isIndex {
				continue
			}
			if _, ok := treeGet(live, path[:i+1]); !ok {
				path = path[:i+1]
				break
			}
		}
		if v, ok := treeGet(run, path); ok {
			live = treePut(live, path, v)
		}
	}
	data, err := stdjson.Marshal(live)
	if err != nil {
		return err
	}
	var next Config
	if err := json.Unmarshal(data, &next); err != nil {
		return err
	}
	// Diff the tree as next marshals it: a list item made above also has
	// the fields nothing set.
	if live, err = configTree(&next); err != nil {
		return err
	}
	next.Auth = c.Auth
	next.env = diffEnv(file, live)
	next.env.carried = true
	*c = next
	return nil
}

// treePut sets the value at path, making any map or list item missing on the
// way, and returns the tree.
func treePut(tree any, path []any, v any) any {
	if len(path) == 0 {
		return v
	}
	switch key := path[0].(type) {
	case string:
		m, ok := tree.(map[string]any)
		if !ok {
			m = map[string]any{}
		}
		m[key] = treePut(m[key], path[1:], v)
		return m
	case int:
		a, _ := tree.([]any)
		for len(a) <= key {
			a = append(a, nil)
		}
		a[key] = treePut(a[key], path[1:], v)
		return a
	}
	return tree
}

// recordEnv re-records the overrides after a save against what was written:
// a value the caller changed is now the file's, and values the defaults
// derived from an override (a URL base made "/x/", a debrid's download keys)
// are overrides too.
func (c *Config) recordEnv(file *Config) {
	written, err := configTree(file)
	if err != nil {
		return
	}
	live, err := configTree(c)
	if err != nil {
		return
	}
	c.env = diffEnv(written, live)
}
