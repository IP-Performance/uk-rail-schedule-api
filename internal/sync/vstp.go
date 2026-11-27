package sync

import (
	"context"
	"encoding/json"
	"log/slog"
	"os"
	"path"
	"strconv"
	"time"
	"uk-rail-schedule-api/internal/schedule"
	"uk-rail-schedule-api/internal/telemetry"

	gostomp "github.com/go-stomp/stomp/v3"
	"gorm.io/gorm"
)

func processVSTPFrame(msg *gostomp.Message, db *gorm.DB, dataDir string) error {
	slog.Debug("Got a message from VSTP subscription")

	// Persist the raw message to disk so it can be replayed after a database deletion
	filename := path.Join(dataDir, "vstp-"+strconv.FormatInt(time.Now().Unix(), 10)+".json")
	os.WriteFile(filename, msg.Body, 0644)

	if err := InsertVSTPFromBytes(msg.Body, db); err != nil {
		slog.Error("Failed to insert vstp message", "error", err)
		telemetry.RecordVSTPFailed(context.Background())
		return err
	}
	telemetry.RecordVSTPProcessed(context.Background())
	return nil
}

// InsertVSTPFromBytes stores the insert vstpfrom bytes behavior.
func InsertVSTPFromBytes(data []byte, db *gorm.DB) error {
	var vstpMsg schedule.VSTPStompMsg

	if err := json.Unmarshal(data, &vstpMsg); err != nil {
		slog.Error("Error decoding STOMP message json", "error", err)
		return err
	}

	parsedTimestamp, err := strconv.ParseInt(vstpMsg.VSTPCIFMsgV1.Timestamp, 10, 64)
	if err != nil {
		slog.Error("Error parsing VSTP timestamp", "error", err, "timestamp", vstpMsg.VSTPCIFMsgV1.Timestamp)
		return err
	}

	sch := vstpMsg.VSTPCIFMsgV1.VSTPSchedule.ToSchedule(time.Unix(parsedTimestamp/1000, 0))
	sch.AugmentSchedule()
	db.Create(&sch)
	return nil
}
