package protocol

import (
	"context"
	"crypto/sha1" // #nosec G505 -- mysql_native_password is SHA-1 based
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/auth"
	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// nativeResponse is the client's mysql_native_password answer.
func nativeResponse(scramble []byte, password string) []byte {
	h1 := sha1.Sum([]byte(password))
	h2 := sha1.Sum(h1[:])
	h3 := sha1.Sum(append(append([]byte(nil), scramble...), h2[:]...))
	out := make([]byte, len(h1))
	for i := range out {
		out[i] = h1[i] ^ h3[i]
	}
	return out
}

// COM_CHANGE_USER logs the connection in again as another user with a
// fresh session (mysql2 changeUser, mysqli::change_user, pools); it was
// an unsupported command. A failed login closes the connection.
func TestComChangeUser(t *testing.T) {
	client, conn := newTestClient(nil)
	client.connID = 7
	client.resetSession()
	client.capabilities = mysqlClientSecureConnection | mysqlClientPluginAuth | mysqlClientConnectWithDB
	client.scramble = make([]byte, 20)
	if _, err := client.server.db.Exec(engine.WithSession(context.Background(), client.session), "SET @leftover = 1"); err != nil {
		t.Fatal(err)
	}
	send := func(user string, authResp []byte, db string) (byte, error) {
		t.Helper()
		payload := []byte{MySQLComChangeUser}
		payload = append(payload, user...)
		payload = append(payload, 0, byte(len(authResp)))
		payload = append(payload, authResp...)
		payload = append(payload, db...)
		payload = append(payload, 0, 45, 0) // database NUL, charset
		payload = append(payload, mysqlNativePassword...)
		payload = append(payload, 0)
		conn.readBuf.Write([]byte{byte(len(payload)), 0, 0, 0})
		conn.readBuf.Write(payload)
		conn.writeBuf.Reset()
		err := client.handleCommand()
		out := conn.writeBuf.Bytes()
		if len(out) < 5 {
			t.Fatalf("no reply: %x", out)
		}
		return out[4], err
	}
	// Without authentication any user is accepted.
	if got, err := send("bob", nil, "shop"); got != 0x00 || err != nil {
		t.Fatalf("change user: reply %#x, %v", got, err)
	}
	if client.username != "bob" || client.database != "shop" {
		t.Errorf("after change: user %q, database %q", client.username, client.database)
	}
	rows, err := client.server.db.Query(engine.WithSession(context.Background(), client.session), "SELECT CURRENT_USER(), @leftover")
	if err != nil {
		t.Fatal(err)
	}
	var user, leftover interface{}
	rows.Next()
	if err := rows.Scan(&user, &leftover); err != nil || user != "bob@%" || leftover != nil {
		t.Errorf("after change: CURRENT_USER() %v, @leftover %v, %v", user, leftover, err)
	}
	rows.Close()

	a := auth.NewAuthenticator()
	defer a.Stop()
	a.Enable()
	if err := a.CreateUser("carol", "Str0ng-Pass-word!", false); err != nil {
		t.Fatal(err)
	}
	client.server.SetAuthenticator(a)
	good := nativeResponse(client.scramble, "Str0ng-Pass-word!")
	if got, err := send("carol", good, ""); got != 0x00 || err != nil {
		t.Fatalf("change to carol: reply %#x, %v", got, err)
	}
	if got, err := send("carol", []byte("wrong-response-20-by"), ""); got != 0xff || err == nil {
		t.Errorf("wrong password: reply %#x, %v (want error and a closed connection)", got, err)
	}
}
