package sync

import (
	"context"
	"log/slog"
	"os"
	"strconv"
	"time"
	"uk-rail-schedule-api/internal/schedule"
	"uk-rail-schedule-api/internal/telemetry"

	gostomp "github.com/go-stomp/stomp/v3"
	"gorm.io/gorm"
)

const trustSubscriptionID = "uk-rail-schedule-api-trust-scotrail-v1"

// ListenForNetworkRailFeeds consumes VSTP and TRUST through one broker
// connection, avoiding parallel sessions with the same account credentials.
func ListenForNetworkRailFeeds(database *gorm.DB, stompURL, login, password, dataDir string) {
	retentionDays := 7
	if value := os.Getenv("TRUST_MOVEMENT_RETENTION_DAYS"); value != "" {
		if parsed, err := strconv.Atoi(value); err == nil && parsed > 0 {
			retentionDays = parsed
		}
	}
	retention := time.Duration(retentionDays) * 24 * time.Hour
	backoff := time.Second
	const maxBackoff = time.Minute

	for {
		conn, err := gostomp.Dial("tcp", stompURL,
			gostomp.ConnOpt.HeartBeat(10*time.Minute, 10*time.Minute),
			gostomp.ConnOpt.Login(login, password),
			gostomp.ConnOpt.Header("client-id", trustSubscriptionID),
		)
		if err != nil {
			slog.Warn("Network Rail STOMP connection failed; retrying", "retry_after", backoff, "error", err)
			telemetry.RecordStompReconnect(context.Background())
			time.Sleep(backoff)
			backoff = min(backoff*2, maxBackoff)
			continue
		}

		vstpSub, err := conn.Subscribe("/topic/VSTP_ALL", gostomp.AckClient)
		if err != nil {
			slog.Warn("VSTP STOMP subscription failed; reconnecting", "error", err)
			_ = conn.Disconnect()
			time.Sleep(backoff)
			backoff = min(backoff*2, maxBackoff)
			continue
		}
		trustSub, err := conn.Subscribe("/topic/TRAIN_MVT_ALL_TOC", gostomp.AckClientIndividual,
			gostomp.SubscribeOpt.Header("activemq.subscriptionName", trustSubscriptionID),
		)
		if err != nil {
			slog.Warn("TRUST STOMP subscription failed; reconnecting", "error", err)
			_ = vstpSub.Unsubscribe()
			_ = conn.Disconnect()
			time.Sleep(backoff)
			backoff = min(backoff*2, maxBackoff)
			continue
		}

		slog.Info("Subscribed to Network Rail VSTP and TRUST feeds",
			"vstp_topic", "VSTP_ALL", "trust_topic", "TRAIN_MVT_ALL_TOC",
			"stored_trust_toc_id", scotrailTrustTocID)
		backoff = time.Second
		pruneTicker := time.NewTicker(10 * time.Minute)
		connected := true
		for connected {
			select {
			case msg, open := <-vstpSub.C:
				if !open || msg == nil || msg.Err != nil || len(msg.Body) == 0 {
					if msg != nil && msg.Err != nil {
						slog.Warn("VSTP subscription ended", "error", msg.Err)
					}
					connected = false
					continue
				}
				if err := processVSTPFrame(msg, database, dataDir); err != nil {
					slog.Error("Could not process VSTP frame; reconnecting without acknowledgement", "error", err)
					connected = false
					continue
				}
				if err := conn.Ack(msg); err != nil {
					slog.Error("Could not acknowledge persisted VSTP frame", "error", err)
					connected = false
				}
			case msg, open := <-trustSub.C:
				if !open || msg == nil || msg.Err != nil || len(msg.Body) == 0 {
					if msg != nil && msg.Err != nil {
						slog.Warn("TRUST subscription ended", "error", msg.Err)
					}
					connected = false
					continue
				}
				if err := persistTrustFrame(database, msg.Body); err != nil {
					slog.Error("Could not persist TRUST frame; reconnecting without acknowledgement", "error", err)
					connected = false
					continue
				}
				if err := conn.Ack(msg); err != nil {
					slog.Error("Could not acknowledge persisted TRUST frame", "error", err)
					connected = false
				}
			case <-pruneTicker.C:
				cutoff := time.Now().UTC().Add(-retention)
				result := database.Where("captured_at < ?", cutoff).Delete(&schedule.TrustMovement{})
				if result.Error != nil {
					slog.Warn("Could not prune expired TRUST movement rows", "error", result.Error)
				} else if result.RowsAffected > 0 {
					slog.Info("Pruned expired TRUST movements", "rows", result.RowsAffected, "retention_days", retentionDays)
				}
				if err := database.Where("updated_at < ?", cutoff).Delete(&schedule.TrustRun{}).Error; err != nil {
					slog.Warn("Could not prune expired TRUST run mappings", "error", err)
				}
			}
		}
		pruneTicker.Stop()
		_ = vstpSub.Unsubscribe()
		_ = trustSub.Unsubscribe()
		_ = conn.Disconnect()
		slog.Warn("Network Rail STOMP feeds disconnected; retrying", "retry_after", backoff)
		time.Sleep(backoff)
		backoff = min(backoff*2, maxBackoff)
	}
}
