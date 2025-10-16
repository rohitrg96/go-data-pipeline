package models
import "time"

type Progress struct {
    JobID          string
    Processed      int
    Pending        int
    PercentComplete float64
    ErrorCount     int
    StartTime      time.Time
    EndTime        *time.Time
    RecordsPerSec  float64
}
