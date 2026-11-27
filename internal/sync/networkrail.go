package sync

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"strconv"
	"strings"
	"time"
	"uk-rail-schedule-api/internal/schedule"
	"uk-rail-schedule-api/internal/telemetry"

	gostomp "github.com/go-stomp/stomp/v3"
	"github.com/go-stomp/stomp/v3/frame"
	"gorm.io/gorm"
)

const (
	networkRailHeartbeat        = 15 * time.Second
	defaultVSTPSubscriptionName = "railsat-manager-vstp"
	defaultTRUSTSubscription    = "railsat-manager-trust-scotrail"
)

type networkRailFailureClass string

const (
	networkRailTransient      networkRailFailureClass = "transient"
	networkRailAuthentication networkRailFailureClass = "authentication"
	networkRailAuthorization  networkRailFailureClass = "authorization"
)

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
	const maxBackoff = 30 * time.Second
	clientID := strings.TrimSpace(os.Getenv("NR_STOMP_CLIENT_ID"))
	if clientID == "" {
		// Network Rail recommends using the feed account login as the stable
		// client-id. Set NR_STOMP_CLIENT_ID when another process uses this login.
		clientID = strings.TrimSpace(login)
	}
	vstpSubscription := envOrDefault("NR_STOMP_VSTP_SUBSCRIPTION", defaultVSTPSubscriptionName)
	trustSubscription := envOrDefault("NR_STOMP_TRUST_SUBSCRIPTION", defaultTRUSTSubscription)

	for {
		conn, err := gostomp.Dial("tcp", stompURL,
			gostomp.ConnOpt.HeartBeat(networkRailHeartbeat, networkRailHeartbeat),
			gostomp.ConnOpt.Login(login, password),
			gostomp.ConnOpt.Header("client-id", clientID),
		)
		if err != nil {
			failureClass := classifyNetworkRailError(err)
			if isNonRetryableNetworkRailError(failureClass) {
				slog.Error("Network Rail STOMP authentication/authorization failure; consumer stopped until corrected and syncd is restarted",
					"failure_class", failureClass, "error", networkRailErrorDetail(err))
				return
			}
			slog.Warn("Network Rail STOMP connection failed; retrying", "retry_after", backoff,
				"failure_class", failureClass, "error", networkRailErrorDetail(err))
			telemetry.RecordStompReconnect(context.Background())
			time.Sleep(backoff)
			backoff = min(backoff*2, maxBackoff)
			continue
		}

		vstpSub, err := conn.Subscribe("/topic/VSTP_ALL", gostomp.AckClientIndividual,
			gostomp.SubscribeOpt.Header("activemq.subscriptionName", vstpSubscription),
		)
		if err != nil {
			_ = conn.Disconnect()
			failureClass := classifyNetworkRailError(err)
			if isNonRetryableNetworkRailError(failureClass) {
				slog.Error("Network Rail VSTP subscription failed with a non-retryable broker error; consumer stopped until corrected and syncd is restarted",
					"failure_class", failureClass, "error", networkRailErrorDetail(err))
				return
			}
			slog.Warn("VSTP STOMP subscription failed; reconnecting", "failure_class", failureClass,
				"error", networkRailErrorDetail(err))
			time.Sleep(backoff)
			backoff = min(backoff*2, maxBackoff)
			continue
		}
		trustSub, err := conn.Subscribe("/topic/TRAIN_MVT_ALL_TOC", gostomp.AckClientIndividual,
			gostomp.SubscribeOpt.Header("activemq.subscriptionName", trustSubscription),
		)
		if err != nil {
			_ = vstpSub.Unsubscribe()
			_ = conn.Disconnect()
			failureClass := classifyNetworkRailError(err)
			if isNonRetryableNetworkRailError(failureClass) {
				slog.Error("Network Rail TRUST subscription failed with a non-retryable broker error; consumer stopped until corrected and syncd is restarted",
					"failure_class", failureClass, "error", networkRailErrorDetail(err))
				return
			}
			slog.Warn("TRUST STOMP subscription failed; reconnecting", "failure_class", failureClass,
				"error", networkRailErrorDetail(err))
			time.Sleep(backoff)
			backoff = min(backoff*2, maxBackoff)
			continue
		}

		slog.Info("Subscribed to Network Rail VSTP and TRUST feeds",
			"vstp_topic", "VSTP_ALL", "trust_topic", "TRAIN_MVT_ALL_TOC",
			"vstp_subscription", vstpSubscription, "trust_subscription", trustSubscription,
			"stored_trust_toc_id", scotrailTrustTocID, "heartbeat", networkRailHeartbeat)
		backoff = time.Second
		pruneTicker := time.NewTicker(10 * time.Minute)
		connected := true
		stopAfterError := false
		for connected {
			select {
			case msg, open := <-vstpSub.C:
				if !open || msg == nil {
					slog.Warn("VSTP subscription ended")
					connected = false
					continue
				}
				if msg.Err != nil {
					failureClass := classifyNetworkRailError(msg.Err)
					logNetworkRailSubscriptionError("VSTP", failureClass, msg.Err)
					stopAfterError = isNonRetryableNetworkRailError(failureClass)
					connected = false
					continue
				}
				if len(msg.Body) == 0 {
					slog.Warn("VSTP subscription returned an empty frame; reconnecting")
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
				if !open || msg == nil {
					slog.Warn("TRUST subscription ended")
					connected = false
					continue
				}
				if msg.Err != nil {
					failureClass := classifyNetworkRailError(msg.Err)
					logNetworkRailSubscriptionError("TRUST", failureClass, msg.Err)
					stopAfterError = isNonRetryableNetworkRailError(failureClass)
					connected = false
					continue
				}
				if len(msg.Body) == 0 {
					slog.Warn("TRUST subscription returned an empty frame; reconnecting")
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
		if stopAfterError {
			return
		}
		slog.Warn("Network Rail STOMP feeds disconnected; retrying", "retry_after", backoff)
		time.Sleep(backoff)
		backoff = min(backoff*2, maxBackoff)
	}
}

func envOrDefault(name, fallback string) string {
	if value := strings.TrimSpace(os.Getenv(name)); value != "" {
		return value
	}
	return fallback
}

func isNonRetryableNetworkRailError(class networkRailFailureClass) bool {
	return class == networkRailAuthentication || class == networkRailAuthorization
}

func classifyNetworkRailError(err error) networkRailFailureClass {
	message := strings.ToLower(networkRailErrorDetail(err))
	switch {
	case containsAny(message, "authorization", "authorisation", "unauthorized", "not authorized",
		"not authorised", "permission denied", "access denied", "forbidden", "not permitted",
		"not subscribed"):
		return networkRailAuthorization
	case containsAny(message, "authentication", "authenticate", "invalid credentials", "bad credentials",
		"incorrect credentials", "invalid username", "invalid password", "login failed",
		"passcode", "not authenticated"):
		return networkRailAuthentication
	default:
		return networkRailTransient
	}
}

func containsAny(value string, fragments ...string) bool {
	for _, fragment := range fragments {
		if strings.Contains(value, fragment) {
			return true
		}
	}
	return false
}

func networkRailErrorDetail(err error) string {
	if err == nil {
		return "unknown STOMP error"
	}
	details := []string{err.Error()}
	var valueError gostomp.Error
	if errors.As(err, &valueError) {
		details = append(details, stompErrorFrameDetail(valueError.Frame)...)
	}
	var pointerError *gostomp.Error
	if errors.As(err, &pointerError) && pointerError != nil {
		details = append(details, stompErrorFrameDetail(pointerError.Frame)...)
	}
	return strings.Join(uniqueNonEmpty(details), " ")
}

func stompErrorFrameDetail(errorFrame *frame.Frame) []string {
	if errorFrame == nil {
		return nil
	}
	details := []string{string(errorFrame.Body)}
	if errorFrame.Header != nil {
		if message := errorFrame.Header.Get("message"); message != "" {
			details = append(details, message)
		}
	}
	return details
}

func uniqueNonEmpty(values []string) []string {
	seen := make(map[string]struct{}, len(values))
	result := make([]string, 0, len(values))
	for _, value := range values {
		value = strings.TrimSpace(value)
		if value == "" {
			continue
		}
		if _, exists := seen[value]; exists {
			continue
		}
		seen[value] = struct{}{}
		result = append(result, value)
	}
	return result
}

func logNetworkRailSubscriptionError(feed string, failureClass networkRailFailureClass, err error) {
	if isNonRetryableNetworkRailError(failureClass) {
		slog.Error("Network Rail STOMP subscription failed with a non-retryable broker error; consumer stopped until access is corrected and syncd is restarted",
			"feed", feed, "failure_class", failureClass, "error", networkRailErrorDetail(err))
		return
	}
	slog.Warn("Network Rail STOMP subscription ended; reconnecting",
		"feed", feed, "failure_class", failureClass, "error", networkRailErrorDetail(err))
}
