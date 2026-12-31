package protocol

import (
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha1" // #nosec G505 -- caching_sha2_password RSA padding is OAEP with SHA-1, as clients use
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"fmt"
	"sync"

	"github.com/cobaltdb/cobaltdb/pkg/auth"
)

const (
	mysqlNativePassword      = "mysql_native_password" // #nosec G101 -- plugin name, not a credential
	mysqlCachingSHA2Password = "caching_sha2_password" // #nosec G101 -- plugin name, not a credential

	// caching_sha2_password AuthMoreData status bytes.
	sha2RequestPublicKey  = 0x02
	sha2FastAuthSuccess   = 0x03
	sha2PerformFullAuth   = 0x04
	mysqlAuthMoreData     = 0x01
	mysqlAuthSwitchHeader = 0xfe
)

// sha2RSAKey is the server's RSA key for caching_sha2_password full
// authentication without TLS: the client encrypts its password with the
// public key, which it asks for. Generated once per process.
var sha2RSAKey struct {
	once sync.Once
	key  *rsa.PrivateKey
	pem  []byte
	err  error
}

func caching2RSAKey() (*rsa.PrivateKey, []byte, error) {
	sha2RSAKey.once.Do(func() {
		key, err := rsa.GenerateKey(rand.Reader, 2048)
		if err != nil {
			sha2RSAKey.err = err
			return
		}
		der, err := x509.MarshalPKIXPublicKey(&key.PublicKey)
		if err != nil {
			sha2RSAKey.err = err
			return
		}
		sha2RSAKey.key = key
		sha2RSAKey.pem = pem.EncodeToMemory(&pem.Block{Type: "PUBLIC KEY", Bytes: der})
	})
	return sha2RSAKey.key, sha2RSAKey.pem, sha2RSAKey.err
}

// authenticate verifies the client's handshake answer with the plugin it
// used: mysql_native_password or caching_sha2_password. A client that
// answered with another plugin (or none it supports) is switched to the
// announced plugin. Only clients without CLIENT_PLUGIN_AUTH send no plugin
// name; they speak mysql_native_password.
func (c *MySQLClient) authenticate(a *auth.Authenticator, source string) error {
	plugin := c.clientPlugin
	if plugin == "" {
		plugin = mysqlNativePassword
	}
	if plugin != mysqlNativePassword && plugin != mysqlCachingSHA2Password {
		plugin = c.server.announcedAuthPlugin()
		if err := c.switchAuthPlugin(plugin); err != nil {
			return err
		}
	} else if len(c.authResponse) == 0 && c.clientPlugin != "" && plugin != c.server.announcedAuthPlugin() {
		// libmysqlclient answers for its own plugin only when the server
		// announced it: otherwise it sends the plugin's name with no data
		// and waits for an AuthSwitchRequest to it, as MySQL sends one
		// for the account's plugin (sysbench and 5.7 clients against the
		// caching_sha2_password default were refused with 1045).
		if err := c.switchAuthPlugin(plugin); err != nil {
			return err
		}
	}
	if plugin == mysqlCachingSHA2Password {
		return c.authenticateCachingSHA2(a, source)
	}
	return a.VerifyMySQLNativeChallengeFrom(c.username, source, c.scramble, c.authResponse)
}

// switchAuthPlugin sends an AuthSwitchRequest for plugin with the
// connection's nonce and reads the client's new answer.
func (c *MySQLClient) switchAuthPlugin(plugin string) error {
	pkt := append([]byte{mysqlAuthSwitchHeader}, plugin...)
	pkt = append(pkt, 0)
	pkt = append(pkt, c.scramble...)
	pkt = append(pkt, 0)
	if err := c.writeAuthPacket(pkt); err != nil {
		return err
	}
	resp, err := c.readHandshakePacket()
	if err != nil {
		return err
	}
	c.authResponse = resp
	c.clientPlugin = plugin
	return nil
}

// writeAuthPacket writes the server's next connection-phase packet.
func (c *MySQLClient) writeAuthPacket(pkt []byte) error {
	c.sequence++
	return c.writePacket(pkt, c.sequence)
}

// authenticateCachingSHA2 runs caching_sha2_password: the fast check
// against the cached digest, or else full authentication, where the client
// sends its password in cleartext over TLS or RSA-encrypted otherwise.
func (c *MySQLClient) authenticateCachingSHA2(a *auth.Authenticator, source string) error {
	err := a.VerifyCachingSHA2FastFrom(c.username, source, c.scramble, c.authResponse)
	if err == nil {
		return c.writeAuthPacket([]byte{mysqlAuthMoreData, sha2FastAuthSuccess})
	}
	if !errors.Is(err, auth.ErrFullAuthRequired) {
		return err
	}
	if err := c.writeAuthPacket([]byte{mysqlAuthMoreData, sha2PerformFullAuth}); err != nil {
		return err
	}
	resp, err := c.readHandshakePacket()
	if err != nil {
		return err
	}
	var password []byte
	if _, isTLS := c.conn.(*tls.Conn); isTLS {
		password = resp
	} else {
		key, pubPEM, err := caching2RSAKey()
		if err != nil {
			return fmt.Errorf("caching_sha2_password: %w", err)
		}
		if len(resp) == 1 && resp[0] == sha2RequestPublicKey {
			if err := c.writeAuthPacket(append([]byte{mysqlAuthMoreData}, pubPEM...)); err != nil {
				return err
			}
			if resp, err = c.readHandshakePacket(); err != nil {
				return err
			}
		}
		// #nosec G401 -- clients pad with OAEP over SHA-1.
		plain, err := rsa.DecryptOAEP(sha1.New(), nil, key, resp, nil)
		if err != nil {
			return a.VerifyCachingSHA2FullFrom(c.username, source, "") // counted as a failure
		}
		for i := range plain {
			plain[i] ^= c.scramble[i%len(c.scramble)]
		}
		password = plain
	}
	defer clear(password)
	if n := len(password); n > 0 && password[n-1] == 0 {
		password = password[:n-1]
	}
	return a.VerifyCachingSHA2FullFrom(c.username, source, string(password))
}
