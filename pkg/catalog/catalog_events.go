package catalog

import (
	"encoding/json"
	"fmt"
	"sort"
	"strings"
)

// Scheduled events (CREATE EVENT). The catalog keeps each event's
// definition, with its times already resolved to UTC, under "event:" +
// lower-case name; the engine runs them (pkg/engine/events.go).

// EventDef is a stored event.
type EventDef struct {
	Name         string `json:"name"`
	At           string `json:"at,omitempty"`    // one-time: UTC "2006-01-02 15:04:05"
	Every        int64  `json:"every,omitempty"` // recurring: interval value
	Unit         string `json:"unit,omitempty"`  // SECOND, MINUTE, HOUR, DAY, WEEK, MONTH, QUARTER, YEAR
	Starts       string `json:"starts,omitempty"`
	Ends         string `json:"ends,omitempty"`
	Preserve     bool   `json:"preserve,omitempty"`
	Disabled     bool   `json:"disabled,omitempty"`
	Comment      string `json:"comment,omitempty"`
	Body         string `json:"body"`
	TimeZone     string `json:"time_zone,omitempty"` // the creating session's zone
	Created      string `json:"created"`
	Altered      string `json:"altered"`
	LastExecuted string `json:"last_executed,omitempty"`
	// SQLMode, CharsetClient and CollationConnection are the creating
	// session's sql_mode, character_set_client and collation_connection
	// (SHOW CREATE EVENT, information_schema.EVENTS); empty when created
	// without a session or before they were kept.
	SQLMode             *string `json:"sql_mode,omitempty"`
	CharsetClient       string  `json:"charset_client,omitempty"`
	CollationConnection string  `json:"collation_connection,omitempty"`
}

// EventCharsets are ev's creation character sets, else the server's
// defaults (utf8mb4 and the database collation).
func (c *Catalog) EventCharsets(ev EventDef) (client, connection string) {
	if ev.CharsetClient != "" {
		return ev.CharsetClient, ev.CollationConnection
	}
	coll := c.DatabaseCollation()
	return collationCharset(coll), coll
}

// EventSQLMode is the sql_mode ev reports: its creating session's, else
// MySQL 8.4's default.
func EventSQLMode(ev EventDef) string { return storedSQLMode(ev.SQLMode) }

func eventKey(name string) string { return "event:" + strings.ToLower(name) }

func (c *Catalog) storeEventDefLocked(def *EventDef) error {
	data, err := json.Marshal(def)
	if err != nil {
		return err
	}
	if c.tree == nil {
		return nil
	}
	return c.tree.Put([]byte(eventKey(def.Name)), data)
}

// CreateEvent stores a new event (MySQL's 1537 when it exists, unless
// ifNotExists).
func (c *Catalog) CreateEvent(def EventDef, ifNotExists bool) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.events == nil {
		c.events = make(map[string]*EventDef)
	}
	key := strings.ToLower(def.Name)
	if _, exists := c.events[key]; exists {
		if ifNotExists {
			return nil
		}
		return fmt.Errorf("Event '%s' already exists", def.Name) //nolint:staticcheck // MySQL's message (1537)
	}
	d := def
	c.events[key] = &d
	c.eventCount.Store(int32(len(c.events)))
	return c.storeEventDefLocked(&d)
}

// UpdateEvent replaces the event called name with def (which may carry
// a new name).
func (c *Catalog) UpdateEvent(name string, def EventDef) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	key := strings.ToLower(name)
	if _, ok := c.events[key]; !ok {
		return fmt.Errorf("Unknown event '%s'", name) //nolint:staticcheck // MySQL's message (1539)
	}
	newKey := strings.ToLower(def.Name)
	if newKey != key {
		if _, taken := c.events[newKey]; taken {
			return fmt.Errorf("Event '%s' already exists", def.Name) //nolint:staticcheck // MySQL's message (1537)
		}
		delete(c.events, key)
		if err := c.deleteCatalogDef(eventKey(name)); err != nil {
			return err
		}
	}
	d := def
	c.events[newKey] = &d
	return c.storeEventDefLocked(&d)
}

// RecordEventRun records a scheduled run of event name on its current
// definition: LastExecuted (when lastExecuted is set) and, for a finished
// ON COMPLETION PRESERVE event, Disabled. The scheduler used to write back
// the copy it read before running the body, which undid an ALTER EVENT
// made meanwhile (a DISABLE was lost and the event kept running). An event
// dropped meanwhile stays dropped.
func (c *Catalog) RecordEventRun(name, lastExecuted string, disable bool) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	cur, ok := c.events[strings.ToLower(name)]
	if !ok {
		return nil
	}
	d := *cur
	if lastExecuted != "" {
		d.LastExecuted = lastExecuted
	}
	if disable {
		d.Disabled = true
	}
	c.events[strings.ToLower(name)] = &d
	return c.storeEventDefLocked(&d)
}

// DropEvent removes an event (MySQL's 1539 when there is none, unless
// ifExists).
func (c *Catalog) DropEvent(name string, ifExists bool) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	key := strings.ToLower(name)
	if _, ok := c.events[key]; !ok {
		if ifExists {
			noteNote(fmt.Errorf("Event %s does not exist", name)) //nolint:staticcheck // MySQL's note 1305
			return nil
		}
		return fmt.Errorf("Unknown event '%s'", name) //nolint:staticcheck // MySQL's message (1539)
	}
	delete(c.events, key)
	c.eventCount.Store(int32(len(c.events)))
	return c.deleteCatalogDef(eventKey(name))
}

// HasEvents reports without acquiring c.mu whether any scheduled events exist.
func (c *Catalog) HasEvents() bool {
	return c.eventCount.Load() > 0
}

// Events returns copies of the stored events, by name.
func (c *Catalog) Events() []EventDef {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.eventsLocked()
}

func (c *Catalog) eventsLocked() []EventDef {
	out := make([]EventDef, 0, len(c.events))
	for _, e := range c.events {
		out = append(out, *e)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

// Event returns one stored event.
func (c *Catalog) Event(name string) (EventDef, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	e, ok := c.events[strings.ToLower(name)]
	if !ok {
		return EventDef{}, false
	}
	return *e, true
}

// loadEventsLocked reads the stored events (Load).
func (c *Catalog) loadEventsLocked() error {
	c.events = make(map[string]*EventDef)
	if c.tree == nil {
		return nil
	}
	iter, err := c.tree.Scan([]byte("event:"), []byte("event;"))
	if err != nil {
		return fmt.Errorf("load catalog: failed to scan events: %w", err)
	}
	defer iter.Close()
	for iter.HasNext() {
		key, value, err := iter.Next()
		if err != nil {
			return fmt.Errorf("load catalog: failed to read event: %w", err)
		}
		if !strings.HasPrefix(string(key), "event:") {
			continue
		}
		var def EventDef
		if err := json.Unmarshal(value, &def); err != nil {
			return fmt.Errorf("load catalog: invalid event %s: %w", key, err)
		}
		c.events[strings.ToLower(def.Name)] = &def
	}
	c.eventCount.Store(int32(len(c.events)))
	return nil
}

// saveEventsLocked writes every event (Save).
func (c *Catalog) saveEventsLocked() error {
	for _, e := range c.events {
		if err := c.storeEventDefLocked(e); err != nil {
			return fmt.Errorf("failed to save event %s: %w", e.Name, err)
		}
	}
	return nil
}
