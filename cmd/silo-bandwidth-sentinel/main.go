package main

import (
	"bytes"
	"context"
	_ "embed"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	pluginv1 "github.com/Silo-Server/silo-plugin-sdk/pkg/pluginproto/silo/plugin/v1"
	sdkruntime "github.com/Silo-Server/silo-plugin-sdk/pkg/pluginsdk/runtime"
	"google.golang.org/protobuf/types/known/structpb"
)

//go:embed manifest.json
var manifestJSON []byte

const (
	pluginVersion         = "0.6.7"
	siloInternalBaseURL   = "http://127.0.0.1:8080"
	defaultNoticeText     = "The server is under heavy usage and needs to stop your high-bandwidth session so that others can view. Please restart your session, and a lower quality will be automatically selected."
	pollIntervalSec       = 60
	killCooldownRuns      = 1
	capTerminatedUserKbps = 8000
	maxActivityItems      = 12
)

type SentinelConfig struct {
	SiloURL             string
	SiloAPIKey          string
	VIPGroupID          string
	DiscordWebhookURL   string
	MobileThresholdMbps float64
	MobileMaxKbps       int
	TabletThresholdMbps float64
	TabletMaxKbps       int
	OtherThresholdMbps  float64
	OtherMaxKbps        int
	KillThresholdMbps   float64
	TerminationNotice   string
}

func defaultConfig() SentinelConfig {
	return SentinelConfig{
		TerminationNotice: defaultNoticeText,
	}
}

func valueToString(v *structpb.Value) string {
	if v == nil {
		return ""
	}
	switch k := v.GetKind().(type) {
	case *structpb.Value_StringValue:
		return strings.TrimSpace(k.StringValue)
	case *structpb.Value_NumberValue:
		return strconv.FormatFloat(k.NumberValue, 'f', -1, 64)
	case *structpb.Value_BoolValue:
		return strconv.FormatBool(k.BoolValue)
	default:
		return ""
	}
}

func setField(cfg *SentinelConfig, key, raw string) {
	trimmed := strings.TrimSpace(raw)
	switch key {
	case "silo_api_key":
		if trimmed != "" {
			cfg.SiloAPIKey = trimmed
		}
	case "vip_group_id":
		cfg.VIPGroupID = trimmed
	case "discord_webhook_url":
		if trimmed != "" {
			cfg.DiscordWebhookURL = trimmed
		}
	case "mobile_threshold_mbps":
		if trimmed == "" {
			cfg.MobileThresholdMbps = 0
		} else if f, err := strconv.ParseFloat(trimmed, 64); err == nil {
			cfg.MobileThresholdMbps = f
		}
	case "mobile_max_bitrate_kbps":
		if trimmed == "" {
			cfg.MobileMaxKbps = 0
		} else if n, err := strconv.Atoi(trimmed); err == nil && n > 0 {
			cfg.MobileMaxKbps = n
		}
	case "tablet_threshold_mbps":
		if trimmed == "" {
			cfg.TabletThresholdMbps = 0
		} else if f, err := strconv.ParseFloat(trimmed, 64); err == nil {
			cfg.TabletThresholdMbps = f
		}
	case "tablet_max_bitrate_kbps":
		if trimmed == "" {
			cfg.TabletMaxKbps = 0
		} else if n, err := strconv.Atoi(trimmed); err == nil && n > 0 {
			cfg.TabletMaxKbps = n
		}
	case "other_threshold_mbps":
		if trimmed == "" {
			cfg.OtherThresholdMbps = 0
		} else if f, err := strconv.ParseFloat(trimmed, 64); err == nil {
			cfg.OtherThresholdMbps = f
		}
	case "other_max_bitrate_kbps":
		if trimmed == "" {
			cfg.OtherMaxKbps = 0
		} else if n, err := strconv.Atoi(trimmed); err == nil && n > 0 {
			cfg.OtherMaxKbps = n
		}
	case "kill_threshold_mbps":
		if trimmed == "" {
			cfg.KillThresholdMbps = 0
		} else if f, err := strconv.ParseFloat(trimmed, 64); err == nil {
			cfg.KillThresholdMbps = f
		}
	case "termination_notice":
		if trimmed != "" {
			cfg.TerminationNotice = trimmed
		} else {
			cfg.TerminationNotice = defaultNoticeText
		}
	}
}

func applyConfigEntries(entries []*pluginv1.ConfigEntry) SentinelConfig {
	cfg := defaultConfig()
	for _, entry := range entries {
		if entry == nil || entry.GetValue() == nil {
			continue
		}
		fields := entry.GetValue().GetFields()
		if v, ok := fields[entry.GetKey()]; ok {
			setField(&cfg, entry.GetKey(), valueToString(v))
		}
		if v, ok := fields["value"]; ok {
			setField(&cfg, entry.GetKey(), valueToString(v))
		}
		for k, v := range fields {
			setField(&cfg, k, valueToString(v))
		}
	}
	if strings.TrimSpace(cfg.TerminationNotice) == "" {
		cfg.TerminationNotice = defaultNoticeText
	}
	return cfg
}

func isValidHTTPURL(raw string) bool {
	u, err := url.Parse(strings.TrimSpace(raw))
	if err != nil {
		return false
	}
	return (u.Scheme == "http" || u.Scheme == "https") && u.Host != ""
}

func extractLocalURLFromSettings(raw []byte) string {
	var top map[string]any
	if json.Unmarshal(raw, &top) != nil || top == nil {
		return ""
	}
	lookup := func(m map[string]any) string {
		if m == nil {
			return ""
		}
		for _, k := range []string{"server.local_url", "local_url", "server_local_url"} {
			if v, ok := m[k]; ok && v != nil {
				s := strings.TrimSpace(fmt.Sprint(v))
				if isValidHTTPURL(s) {
					return strings.TrimRight(s, "/")
				}
			}
		}
		if srv, ok := m["server"].(map[string]any); ok {
			if v, ok := srv["local_url"]; ok && v != nil {
				s := strings.TrimSpace(fmt.Sprint(v))
				if isValidHTTPURL(s) {
					return strings.TrimRight(s, "/")
				}
			}
		}
		return ""
	}
	if vals, ok := top["values"].(map[string]any); ok {
		if found := lookup(vals); found != "" {
			return found
		}
	}
	return lookup(top)
}

type streamInfo struct {
	SessionID string
	UserID    string
	Username  string
	DevClass  string
	Priority  int
	Mbps      float64
	StartedAt string
}

type SentinelDaemon struct {
	mu              sync.Mutex
	cfg             SentinelConfig
	httpClient      *http.Client
	exemptCache     map[string]bool
	userNameCache   map[string]string
	cappedUsers     map[string]int
	lastAlertedCap  map[string]int
	thresholdBreach bool
	runsSinceKill   int
	lastStatsLine   string
	activityLog     []string
}

func NewSentinelDaemon() *SentinelDaemon {
	return &SentinelDaemon{
		cfg:            defaultConfig(),
		httpClient:     &http.Client{Timeout: 8 * time.Second},
		exemptCache:    make(map[string]bool),
		userNameCache:  make(map[string]string),
		cappedUsers:    make(map[string]int),
		lastAlertedCap: make(map[string]int),
		runsSinceKill:  killCooldownRuns,
	}
}

func (d *SentinelDaemon) recordActivity(msg string) {
	stamped := fmt.Sprintf("[%s] %s", time.Now().Format("15:04:05"), msg)
	d.activityLog = append(d.activityLog, stamped)
	if len(d.activityLog) > maxActivityItems {
		d.activityLog = d.activityLog[len(d.activityLog)-maxActivityItems:]
	}
	log.Printf("bandwidth-sentinel: %s", msg)
}

func (d *SentinelDaemon) sendDiscordAlert(ctx context.Context, webhookURL, content string) {
	u := strings.TrimSpace(webhookURL)
	if !isValidHTTPURL(u) || strings.TrimSpace(content) == "" {
		return
	}
	payload, err := json.Marshal(map[string]any{
		"content": content,
	})
	if err != nil {
		return
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, u, bytes.NewReader(payload))
	if err != nil {
		return
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := d.httpClient.Do(req)
	if err != nil {
		log.Printf("bandwidth-sentinel: discord alert failed: %v", err)
		return
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		log.Printf("bandwidth-sentinel: discord alert returned HTTP %d", resp.StatusCode)
	}
}

func (d *SentinelDaemon) UpdateConfig(entries []*pluginv1.ConfigEntry) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.cfg = applyConfigEntries(entries)
	d.exemptCache = make(map[string]bool)
	d.userNameCache = make(map[string]string)
	d.lastAlertedCap = make(map[string]int)
	d.thresholdBreach = false
	d.recordActivity(fmt.Sprintf("settings saved (vip_group=%q)", d.cfg.VIPGroupID))
}

func (d *SentinelDaemon) snapshotConfig() SentinelConfig {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.cfg
}

func (d *SentinelDaemon) doJSONAt(ctx context.Context, baseURL, apiKey, method, path string, payload any, headers map[string]string) (int, http.Header, []byte, error) {
	var bodyReader io.Reader
	if payload != nil {
		raw, err := json.Marshal(payload)
		if err != nil {
			return 0, nil, nil, err
		}
		bodyReader = bytes.NewReader(raw)
	}
	req, err := http.NewRequestWithContext(ctx, method, strings.TrimRight(baseURL, "/")+path, bodyReader)
	if err != nil {
		return 0, nil, nil, err
	}
	req.Header.Set("Authorization", "Bearer "+apiKey)
	req.Header.Set("Accept", "application/json")
	if payload != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := d.httpClient.Do(req)
	if err != nil {
		return 0, nil, nil, err
	}
	defer resp.Body.Close()
	rawResp, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, resp.Header, rawResp, nil
}

func (d *SentinelDaemon) resolveLocalBaseURL(ctx context.Context, cfg SentinelConfig) (string, error) {
	var lastErr error
	for _, path := range []string{"/api/v2/admin/settings/effective", "/api/v2/admin/settings"} {
		st, _, raw, err := d.doJSONAt(ctx, siloInternalBaseURL, cfg.SiloAPIKey, http.MethodGet, path, nil, nil)
		if err != nil {
			lastErr = fmt.Errorf("failed reading Silo settings from %s%s: %v", siloInternalBaseURL, path, err)
			continue
		}
		if st == http.StatusUnauthorized || st == http.StatusForbidden {
			return "", fmt.Errorf("Silo rejected the API key while reading settings (HTTP %d)", st)
		}
		if st == http.StatusOK {
			if addr := extractLocalURLFromSettings(raw); isValidHTTPURL(addr) {
				d.mu.Lock()
				d.cfg.SiloURL = addr
				d.mu.Unlock()
				return addr, nil
			}
			lastErr = fmt.Errorf("Local Server url not set in Silo settings")
		} else if lastErr == nil {
			lastErr = fmt.Errorf("Silo settings check returned HTTP %d", st)
		}
	}
	if lastErr != nil {
		return "", lastErr
	}
	return "", fmt.Errorf("Local Server url not set in Silo settings")
}

func (d *SentinelDaemon) doJSON(ctx context.Context, cfg SentinelConfig, method, path string, payload any, headers map[string]string) (int, http.Header, []byte, error) {
	baseURL, err := d.resolveLocalBaseURL(ctx, cfg)
	if err != nil {
		return 0, nil, nil, err
	}
	return d.doJSONAt(ctx, baseURL, cfg.SiloAPIKey, method, path, payload, headers)
}

type configCheckServer struct {
	pluginv1.UnimplementedConfigurationChecksServer
	daemon *SentinelDaemon
}

func (c *configCheckServer) TestConfiguration(ctx context.Context, req *pluginv1.TestConfigurationRequest) (*pluginv1.TestConfigurationResponse, error) {
	staged := applyConfigEntries(req.GetConfig())
	if strings.TrimSpace(staged.SiloAPIKey) == "" {
		c.daemon.mu.Lock()
		staged.SiloAPIKey = strings.TrimSpace(c.daemon.cfg.SiloAPIKey)
		c.daemon.mu.Unlock()
	}
	if strings.TrimSpace(staged.SiloAPIKey) == "" {
		return &pluginv1.TestConfigurationResponse{
			Ok:      false,
			Message: "Enter an unscoped Silo Admin API Key.",
		}, nil
	}

	baseURL, err := c.daemon.resolveLocalBaseURL(ctx, staged)
	if err != nil {
		return &pluginv1.TestConfigurationResponse{
			Ok:      false,
			Message: err.Error(),
		}, nil
	}

	status, _, raw, err := c.daemon.doJSONAt(ctx, baseURL, staged.SiloAPIKey, http.MethodGet, "/api/v2/admin/sessions", nil, nil)
	if err != nil {
		return &pluginv1.TestConfigurationResponse{
			Ok:      false,
			Message: fmt.Sprintf("Could not reach Silo at %s: %v", baseURL, err),
		}, nil
	}
	if status == http.StatusUnauthorized || status == http.StatusForbidden {
		return &pluginv1.TestConfigurationResponse{
			Ok:      false,
			Message: fmt.Sprintf("Silo rejected the API key (HTTP %d).", status),
		}, nil
	}
	if status < 200 || status >= 300 {
		detail := strings.TrimSpace(string(raw))
		if len(detail) > 160 {
			detail = detail[:160]
		}
		return &pluginv1.TestConfigurationResponse{
			Ok:      false,
			Message: fmt.Sprintf("Silo admin check returned HTTP %d: %s", status, detail),
		}, nil
	}

	c.daemon.mu.Lock()
	stats := c.daemon.lastStatsLine
	var lastAct string
	if len(c.daemon.activityLog) > 0 {
		lastAct = c.daemon.activityLog[len(c.daemon.activityLog)-1]
	}
	c.daemon.mu.Unlock()
	if stats == "" {
		stats = "no stream poll recorded yet"
	}
	msg := fmt.Sprintf("Connected to %s (%s)", baseURL, stats)
	if lastAct != "" {
		msg += " | last: " + lastAct
	}
	return &pluginv1.TestConfigurationResponse{
		Ok:      true,
		Message: msg,
	}, nil
}

type scheduledTaskServer struct {
	pluginv1.UnimplementedScheduledTaskServer
	daemon *SentinelDaemon
}

func (s *scheduledTaskServer) Run(ctx context.Context, _ *pluginv1.RunScheduledTaskRequest) (*pluginv1.RunScheduledTaskResponse, error) {
	s.daemon.tick(ctx)
	return &pluginv1.RunScheduledTaskResponse{}, nil
}

func classifyDevice(s map[string]any) string {
	family := strings.ToLower(strings.TrimSpace(fmt.Sprint(s["client_family"])))
	if family == "tv" || family == "tablet" || family == "mobile" || family == "web" {
		return family
	}
	combined := strings.ToLower(strings.Join([]string{
		fmt.Sprint(s["device_platform"]),
		fmt.Sprint(s["client_platform"]),
		fmt.Sprint(s["device_type"]),
		fmt.Sprint(s["client_name"]),
		fmt.Sprint(s["device_name"]),
	}, " "))
	for _, k := range []string{"tv", "roku", "appletv", "tizen", "webos", "shield", "firetv", "androidtv", "android tv"} {
		if strings.Contains(combined, k) {
			return "tv"
		}
	}
	for _, k := range []string{"ipad", "tablet"} {
		if strings.Contains(combined, k) {
			return "tablet"
		}
	}
	for _, k := range []string{"ios", "iphone", "android", "mobile"} {
		if strings.Contains(combined, k) {
			return "mobile"
		}
	}
	return "web"
}

func devicePriority(devClass string) int {
	switch devClass {
	case "mobile":
		return 1
	case "tablet":
		return 2
	default:
		return 3
	}
}

func (d *SentinelDaemon) getUserInfo(ctx context.Context, cfg SentinelConfig, userID, fallbackName string) (bool, string) {
	d.mu.Lock()
	if ex, ok := d.exemptCache[userID]; ok {
		uname := d.userNameCache[userID]
		if uname == "" {
			uname = fallbackName
		}
		d.mu.Unlock()
		return ex, uname
	}
	d.mu.Unlock()

	status, _, raw, err := d.doJSON(ctx, cfg, http.MethodGet, "/api/v2/admin/users/"+userID, nil, nil)
	if err == nil && status == http.StatusOK {
		var user map[string]any
		if json.Unmarshal(raw, &user) == nil {
			gid := strings.TrimSpace(fmt.Sprint(user["access_group_id"]))
			role := strings.ToLower(strings.TrimSpace(fmt.Sprint(user["role"])))
			uname := strings.TrimSpace(fmt.Sprint(user["username"]))
			if uname == "" || uname == "<nil>" {
				uname = fallbackName
			}
			isPriv := (fmt.Sprint(user["is_owner"]) == "true") ||
				(fmt.Sprint(user["is_admin"]) == "true") ||
				role == "owner" || role == "admin" || role == "administrator"
			vipMatch := cfg.VIPGroupID != "" && gid == cfg.VIPGroupID
			exempt := isPriv || vipMatch

			d.mu.Lock()
			d.exemptCache[userID] = exempt
			d.userNameCache[userID] = uname
			d.mu.Unlock()
			return exempt, uname
		}
	}
	return false, fallbackName
}

func (d *SentinelDaemon) setUserBitrateCap(ctx context.Context, cfg SentinelConfig, userID, username, devClass string, capKbps *int, totalRemoteMbps, thresholdMbps float64) {
	d.mu.Lock()
	prevCap, already := d.cappedUsers[userID]
	lastAlert := d.lastAlertedCap[userID]
	d.mu.Unlock()

	if capKbps == nil && !already {
		return
	}
	if capKbps != nil && already && prevCap == *capKbps {
		return
	}

	status, hdr, _, err := d.doJSON(ctx, cfg, http.MethodGet, "/api/v2/admin/users/"+userID, nil, nil)
	if err != nil || status != http.StatusOK {
		log.Printf("bandwidth-sentinel: GET user %s (%s) failed status=%d err=%v", username, userID, status, err)
		return
	}
	etag := hdr.Get("ETag")
	if etag == "" {
		etag = hdr.Get("Etag")
	}
	if etag == "" {
		log.Printf("bandwidth-sentinel: missing ETag for user %s (%s)", username, userID)
		return
	}

	var payload any
	if capKbps == nil {
		payload = map[string]any{"max_remote_stream_bitrate_kbps": nil}
	} else {
		payload = map[string]any{"max_remote_stream_bitrate_kbps": *capKbps}
	}

	putStatus, _, putRaw, putErr := d.doJSON(ctx, cfg, http.MethodPut, "/api/v2/admin/users/"+userID, payload, map[string]string{"If-Match": etag})
	if putErr == nil && (putStatus == http.StatusOK || putStatus == http.StatusNoContent) {
		var alertMsg string
		d.mu.Lock()
		if capKbps == nil {
			delete(d.cappedUsers, userID)
			delete(d.lastAlertedCap, userID)
			d.recordActivity(fmt.Sprintf("cleared bitrate cap for %s (%s)", username, userID))
		} else {
			d.cappedUsers[userID] = *capKbps
			d.recordActivity(fmt.Sprintf("capped %s (%s) at %d kbps", username, userID, *capKbps))
			if !already || lastAlert != *capKbps {
				d.lastAlertedCap[userID] = *capKbps
				alertMsg = fmt.Sprintf("Bandwidth Sentinel: Capped **%s** (%s) at **%d kbps** (remote usage %.1f Mbps >= %.1f Mbps threshold).", username, devClass, *capKbps, totalRemoteMbps, thresholdMbps)
			}
		}
		d.mu.Unlock()
		if alertMsg != "" {
			d.sendDiscordAlert(ctx, cfg.DiscordWebhookURL, alertMsg)
		}
		return
	}
	log.Printf("bandwidth-sentinel: PUT user cap %s (%s) failed status=%d err=%v body=%s", username, userID, putStatus, putErr, strings.TrimSpace(string(putRaw)))
}

func (d *SentinelDaemon) terminateSession(ctx context.Context, cfg SentinelConfig, st streamInfo, totalRemoteMbps float64) {
	notice := strings.TrimSpace(cfg.TerminationNotice)
	if notice == "" {
		notice = defaultNoticeText
	}
	_, _, _, _ = d.doJSON(ctx, cfg, http.MethodPost, "/api/v2/admin/sessions/"+st.SessionID+"/message", map[string]any{
		"title":   "Bandwidth Limit",
		"message": notice,
	}, nil)
	time.Sleep(2 * time.Second)

	status, _, raw, err := d.doJSON(ctx, cfg, http.MethodPost, "/api/v2/admin/sessions/"+st.SessionID+"/terminate", map[string]any{
		"reason": notice,
	}, nil)
	if err == nil && (status == http.StatusOK || status == http.StatusNoContent) {
		d.mu.Lock()
		d.runsSinceKill = 0
		d.recordActivity(fmt.Sprintf("stopped %s's %s stream (%.1f Mbps)", st.Username, st.DevClass, st.Mbps))
		d.mu.Unlock()
		d.sendDiscordAlert(ctx, cfg.DiscordWebhookURL, fmt.Sprintf("Bandwidth Sentinel: Emergency Brake stopped **%s**'s %s stream (%.1f Mbps; remote usage %.1f Mbps >= %.1f Mbps limit).", st.Username, st.DevClass, st.Mbps, totalRemoteMbps, cfg.KillThresholdMbps))
		return
	}
	log.Printf("bandwidth-sentinel: terminate session %s failed status=%d err=%v body=%s", st.SessionID, status, err, strings.TrimSpace(string(raw)))
}

func (d *SentinelDaemon) tick(ctx context.Context) {
	cfg := d.snapshotConfig()
	if strings.TrimSpace(cfg.SiloAPIKey) == "" {
		return
	}
	status, _, raw, err := d.doJSON(ctx, cfg, http.MethodGet, "/api/v2/admin/sessions?include_egress=true", nil, nil)
	if status == http.StatusUnprocessableEntity {
		status, _, raw, err = d.doJSON(ctx, cfg, http.MethodGet, "/api/v2/admin/sessions", nil, nil)
	}
	if err != nil || status != http.StatusOK {
		log.Printf("bandwidth-sentinel: sessions poll status=%d err=%v body=%s", status, err, strings.TrimSpace(string(raw)))
		return
	}

	var sessions []map[string]any
	if err := json.Unmarshal(raw, &sessions); err != nil {
		var wrapper struct {
			Items    []map[string]any `json:"items"`
			Sessions []map[string]any `json:"sessions"`
		}
		if err2 := json.Unmarshal(raw, &wrapper); err2 == nil {
			if len(wrapper.Items) > 0 {
				sessions = wrapper.Items
			} else {
				sessions = wrapper.Sessions
			}
		}
	}

	var totalMbps, totalRemoteMbps, mobileMbps, tabletMbps, otherMbps float64
	var activeRemoteCount int
	var eligible []streamInfo

	for _, s := range sessions {
		if strings.ToLower(fmt.Sprint(s["state"])) == "stopped" {
			continue
		}
		isLocal := fmt.Sprint(s["stream_location"]) == "local"
		var kbps float64
		for _, k := range []string{"target_bitrate_kbps", "transcode_bitrate_kbps", "stream_bitrate_kbps", "bitrate_kbps", "source_bitrate_kbps"} {
			if v, ok := s[k]; ok && v != nil {
				if f, err := strconv.ParseFloat(fmt.Sprint(v), 64); err == nil && f > 0 {
					kbps = f
					break
				}
			}
		}
		mbps := kbps / 1000.0
		totalMbps += mbps
		devClass := classifyDevice(s)
		if !isLocal {
			totalRemoteMbps += mbps
			activeRemoteCount++
			switch devClass {
			case "mobile":
				mobileMbps += mbps
			case "tablet":
				tabletMbps += mbps
			default:
				otherMbps += mbps
			}
		}

		rawAuth := strings.TrimSpace(fmt.Sprint(s["auth_user_id"]))
		rawUID := strings.TrimSpace(fmt.Sprint(s["user_id"]))
		accountID := ""
		if rawAuth != "" && rawAuth != "<nil>" && rawAuth != "0" {
			accountID = rawAuth
		} else if rawUID != "" && rawUID != "<nil>" && rawUID != "0" {
			accountID = rawUID
		}
		fallbackName := strings.TrimSpace(fmt.Sprint(s["username"]))
		if fallbackName == "" || fallbackName == "<nil>" {
			fallbackName = accountID
		}

		exempt := true
		uname := fallbackName
		if accountID != "" {
			exempt, uname = d.getUserInfo(ctx, cfg, accountID, fallbackName)
		}

		sid := strings.TrimSpace(fmt.Sprint(s["id"]))
		if sid == "" || sid == "<nil>" {
			sid = strings.TrimSpace(fmt.Sprint(s["session_id"]))
		}

		if !isLocal && accountID != "" && !exempt {
			eligible = append(eligible, streamInfo{
				SessionID: sid,
				UserID:    accountID,
				Username:  uname,
				DevClass:  devClass,
				Priority:  devicePriority(devClass),
				Mbps:      mbps,
				StartedAt: fmt.Sprint(s["started_at"]),
			})
		}
	}

	d.mu.Lock()
	d.runsSinceKill++
	runsSinceKill := d.runsSinceKill
	wasBreached := d.thresholdBreach
	d.mu.Unlock()

	type capTarget struct {
		capKbps       int
		devClass      string
		thresholdMbps float64
	}
	desiredCaps := make(map[string]capTarget)
	userNames := make(map[string]string)
	anyThresholdExceeded := false

	for _, st := range eligible {
		userNames[st.UserID] = st.Username
		var target *capTarget
		switch st.DevClass {
		case "mobile":
			if cfg.MobileThresholdMbps > 0 && totalRemoteMbps >= cfg.MobileThresholdMbps {
				anyThresholdExceeded = true
				if cfg.MobileMaxKbps > 0 {
					target = &capTarget{capKbps: cfg.MobileMaxKbps, devClass: st.DevClass, thresholdMbps: cfg.MobileThresholdMbps}
				}
			}
		case "tablet":
			if cfg.TabletThresholdMbps > 0 && totalRemoteMbps >= cfg.TabletThresholdMbps {
				anyThresholdExceeded = true
				if cfg.TabletMaxKbps > 0 {
					target = &capTarget{capKbps: cfg.TabletMaxKbps, devClass: st.DevClass, thresholdMbps: cfg.TabletThresholdMbps}
				}
			}
		default:
			if cfg.OtherThresholdMbps > 0 && totalRemoteMbps >= cfg.OtherThresholdMbps {
				anyThresholdExceeded = true
				if cfg.OtherMaxKbps > 0 {
					target = &capTarget{capKbps: cfg.OtherMaxKbps, devClass: st.DevClass, thresholdMbps: cfg.OtherThresholdMbps}
				}
			}
		}
		if target != nil {
			if existing, ok := desiredCaps[st.UserID]; !ok || target.capKbps < existing.capKbps {
				desiredCaps[st.UserID] = *target
			}
		}
	}

	if anyThresholdExceeded && !wasBreached {
		d.sendDiscordAlert(ctx, cfg.DiscordWebhookURL, fmt.Sprintf("Bandwidth Sentinel: Remote bandwidth threshold exceeded (**%.1f Mbps** remote, %d remote streams).", totalRemoteMbps, activeRemoteCount))
	}
	d.mu.Lock()
	d.thresholdBreach = anyThresholdExceeded
	d.mu.Unlock()

	for uid, t := range desiredCaps {
		val := t.capKbps
		d.setUserBitrateCap(ctx, cfg, uid, userNames[uid], t.devClass, &val, totalRemoteMbps, t.thresholdMbps)
	}

	if cfg.KillThresholdMbps > 0 && totalRemoteMbps >= cfg.KillThresholdMbps && len(eligible) > 0 && runsSinceKill >= killCooldownRuns {
		sort.Slice(eligible, func(i, j int) bool {
			if eligible[i].Mbps != eligible[j].Mbps {
				return eligible[i].Mbps > eligible[j].Mbps
			}
			if eligible[i].Priority != eligible[j].Priority {
				return eligible[i].Priority < eligible[j].Priority
			}
			return eligible[i].StartedAt > eligible[j].StartedAt
		})
		victim := eligible[0]
		capKill := capTerminatedUserKbps
		d.setUserBitrateCap(ctx, cfg, victim.UserID, victim.Username, victim.DevClass, &capKill, totalRemoteMbps, cfg.KillThresholdMbps)
		d.terminateSession(ctx, cfg, victim, totalRemoteMbps)
	}

	d.mu.Lock()
	cappedList := make([]string, 0, len(d.cappedUsers))
	for uid, kbpsCap := range d.cappedUsers {
		name := d.userNameCache[uid]
		if name == "" {
			name = uid
		}
		cappedList = append(cappedList, fmt.Sprintf("%s:%dkbps", name, kbpsCap))
	}
	sort.Strings(cappedList)
	cappedStr := "none"
	if len(cappedList) > 0 {
		cappedStr = strings.Join(cappedList, ",")
	}
	statusLabel := "normal"
	if len(d.cappedUsers) > 0 || anyThresholdExceeded {
		statusLabel = "capping"
	}
	d.lastStatsLine = fmt.Sprintf("remote=%.1f Mbps | remote_streams=%d | capped_users=%d", totalRemoteMbps, activeRemoteCount, len(d.cappedUsers))
	log.Printf("bandwidth-sentinel: tick total=%.1f Mbps remote=%.1f Mbps (mob=%.1f tab=%.1f other=%.1f) streams=%d remote=%d capped=[%s] status=%s",
		totalMbps, totalRemoteMbps, mobileMbps, tabletMbps, otherMbps, len(sessions), activeRemoteCount, cappedStr, statusLabel)
	d.mu.Unlock()
}

func (d *SentinelDaemon) RunLoop(ctx context.Context) {
	ticker := time.NewTicker(pollIntervalSec * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			d.tick(ctx)
		}
	}
}

func main() {
	if len(os.Args) > 1 && os.Args[1] == "manifest" {
		sdkruntime.ServeManifest(manifestJSON, pluginVersion, sdkruntime.CapabilityServers{})
		return
	}

	daemon := NewSentinelDaemon()
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()
	go daemon.RunLoop(ctx)

	sdkruntime.ServeManifestWithOptions(
		manifestJSON,
		pluginVersion,
		sdkruntime.CapabilityServers{
			ScheduledTask: &scheduledTaskServer{daemon: daemon},
		},
		sdkruntime.WithConfigure(func(_ context.Context, entries []*pluginv1.ConfigEntry) error {
			daemon.UpdateConfig(entries)
			return nil
		}),
		sdkruntime.WithConfigurationChecks(&configCheckServer{daemon: daemon}),
	)
}
