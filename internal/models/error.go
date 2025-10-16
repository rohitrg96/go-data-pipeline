package models
import "time"

type RecordError struct {
    JobID     string
    RecordID  string
    Stage     string   // "validation", "transform", etc.
    Message   string
    Timestamp time.Time
}
