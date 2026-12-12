package backup

import "context"

// copyWALFiles copies WAL files to the backup with the configured key (tests).
func (m *Manager) copyWALFiles(ctx context.Context, backup *Backup) error {
	var encKey []byte
	if backup.Encrypted || m.config.Encrypt {
		var err error
		encKey, err = loadBackupKey(m.config.KeyFile)
		if err != nil {
			return err
		}
		defer clear(encKey)
	}
	return m.copyWALFilesWithKey(ctx, backup, encKey)
}
