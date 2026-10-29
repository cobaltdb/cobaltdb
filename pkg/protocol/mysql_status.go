package protocol

// statusVariables are the server's connection counters for SHOW STATUS
// (engine.DB.AddStatusSource).
func (s *MySQLServer) statusVariables() map[string]int64 {
	s.mu.Lock()
	connected := int64(len(s.clients))
	sessions := make([]*MySQLClient, 0, len(s.sessions))
	for _, c := range s.sessions {
		sessions = append(sessions, c)
	}
	s.mu.Unlock()
	running := int64(0)
	for _, c := range sessions {
		if _, _, info, _ := c.activity.snapshot(); info != "" {
			running++
		}
	}
	return map[string]int64{
		"Threads_connected":    connected,
		"Threads_running":      running,
		"Connections":          s.connections.Load(),
		"Aborted_connects":     s.abortedConnects.Load(),
		"Max_used_connections": s.maxUsed.Load(),
	}
}
