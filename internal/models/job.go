package models
import "time"

type Job struct {
    ID        string       // unique job ID
    Status    string       // pending | running | completed | failed | cancelled
    CreatedAt time.Time
    StartedAt *time.Time   // pointer because might be nil
    FinishedAt *time.Time
    TotalRecords int       // how many records expected (optional)
}
