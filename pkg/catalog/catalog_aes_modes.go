package catalog

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/hkdf"
	"crypto/pbkdf2"
	"crypto/sha512"
	"errors"
	"fmt"
	"strings"
)

// AES_ENCRYPT/AES_DECRYPT under the session's block_encryption_mode, as
// MySQL's my_aes_openssl.cc runs them: the key folded into the key size
// by XOR, ECB and CBC padded as PKCS#7, CFB1/CFB8/CFB128 and OFB stream
// modes without padding. The modes with an IV need the third argument
// (1582 without it, 1882 when shorter than 16 bytes; only its first 16
// bytes count); ECB ignores it with warning 1618.

// sessionBlockEncryptionMode is the bound session's block_encryption_mode,
// MySQL's default aes-128-ecb otherwise.
func sessionBlockEncryptionMode() string {
	if r, ok := boundUserVariables().(SessionVariableReader); ok {
		if v, ok := r.SessionSystemVariable("block_encryption_mode"); ok {
			if s, ok := v.(string); ok && s != "" {
				return strings.ToLower(s)
			}
		}
	}
	return "aes-128-ecb"
}

// mysqlAESArgs reads the key size and mode of block_encryption_mode and
// checks the IV argument.
func mysqlAESArgs(fn string, args []interface{}) (keyBytes int, mode string, iv []byte, err error) {
	keyBytes, mode = 16, "ecb"
	if bits, m, ok := strings.Cut(strings.TrimPrefix(sessionBlockEncryptionMode(), "aes-"), "-"); ok {
		switch bits {
		case "192":
			keyBytes = 24
		case "256":
			keyBytes = 32
		}
		mode = m
	}
	if mode == "ecb" {
		if len(args) == 3 {
			noteWarning(errors.New("<IV> option ignored"))
		}
		return keyBytes, mode, nil, nil
	}
	if len(args) < 3 {
		return 0, "", nil, fmt.Errorf("Incorrect parameter count in the call to native function '%s'", fn) //nolint:staticcheck // MySQL's message (1582)
	}
	ivText := ""
	if args[2] != nil {
		ivText = ValueToStringKey(args[2])
	}
	if len(ivText) < aes.BlockSize {
		return 0, "", nil, fmt.Errorf("The initialization vector supplied to %s is too short. Must be at least %d bytes long", fn, aes.BlockSize) //nolint:staticcheck // MySQL's message (1882)
	}
	return keyBytes, mode, []byte(ivText[:aes.BlockSize]), nil
}

// mysqlAESKeyOf folds key into n bytes (each byte XORed into position
// i mod n).
func mysqlAESKeyOf(key string, n int) []byte {
	k := make([]byte, n)
	for i := 0; i < len(key); i++ {
		k[i%n] ^= key[i]
	}
	return k
}

// mysqlAESCrypt encrypts or decrypts data; ok is false for a ciphertext
// that does not decrypt (wrong length or padding: NULL).
func mysqlAESCrypt(encrypt bool, data, key []byte, mode string, iv []byte) ([]byte, bool) {
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, false
	}
	switch mode {
	case "ecb", "cbc":
		if encrypt {
			pad := aes.BlockSize - len(data)%aes.BlockSize
			buf := make([]byte, len(data), len(data)+pad)
			copy(buf, data)
			for i := 0; i < pad; i++ {
				buf = append(buf, byte(pad))
			}
			out := make([]byte, len(buf))
			if mode == "cbc" {
				cipher.NewCBCEncrypter(block, iv).CryptBlocks(out, buf)
			} else {
				for i := 0; i < len(buf); i += aes.BlockSize {
					block.Encrypt(out[i:i+aes.BlockSize], buf[i:i+aes.BlockSize])
				}
			}
			return out, true
		}
		if len(data) == 0 || len(data)%aes.BlockSize != 0 {
			return nil, false
		}
		out := make([]byte, len(data))
		if mode == "cbc" {
			cipher.NewCBCDecrypter(block, iv).CryptBlocks(out, data)
		} else {
			for i := 0; i < len(data); i += aes.BlockSize {
				block.Decrypt(out[i:i+aes.BlockSize], data[i:i+aes.BlockSize])
			}
		}
		pad := int(out[len(out)-1])
		if pad == 0 || pad > aes.BlockSize {
			return nil, false
		}
		for _, b := range out[len(out)-pad:] {
			if int(b) != pad {
				return nil, false
			}
		}
		return out[:len(out)-pad], true
	case "ofb":
		out := make([]byte, len(data))
		stream := make([]byte, aes.BlockSize)
		copy(stream, iv)
		for i := range data {
			if i%aes.BlockSize == 0 {
				block.Encrypt(stream, stream)
			}
			out[i] = data[i] ^ stream[i%aes.BlockSize]
		}
		return out, true
	case "cfb128":
		out := make([]byte, len(data))
		reg := make([]byte, aes.BlockSize)
		copy(reg, iv)
		ks := make([]byte, aes.BlockSize)
		for i := range data {
			j := i % aes.BlockSize
			if j == 0 {
				block.Encrypt(ks, reg)
			}
			out[i] = data[i] ^ ks[j]
			if encrypt {
				reg[j] = out[i]
			} else {
				reg[j] = data[i]
			}
		}
		return out, true
	case "cfb8":
		out := make([]byte, len(data))
		reg := make([]byte, aes.BlockSize)
		copy(reg, iv)
		ks := make([]byte, aes.BlockSize)
		for i := range data {
			block.Encrypt(ks, reg)
			out[i] = data[i] ^ ks[0]
			c := out[i]
			if !encrypt {
				c = data[i]
			}
			copy(reg, reg[1:])
			reg[aes.BlockSize-1] = c
		}
		return out, true
	case "cfb1":
		out := make([]byte, len(data))
		reg := make([]byte, aes.BlockSize)
		copy(reg, iv)
		ks := make([]byte, aes.BlockSize)
		for i := range data {
			for bit := 7; bit >= 0; bit-- {
				block.Encrypt(ks, reg)
				in := (data[i] >> uint(bit)) & 1
				o := in ^ (ks[0] >> 7)
				out[i] |= o << uint(bit)
				c := o
				if !encrypt {
					c = in
				}
				// Shift the register left one bit, c entering at the end.
				for k := 0; k < aes.BlockSize-1; k++ {
					reg[k] = reg[k]<<1 | reg[k+1]>>7
				}
				reg[aes.BlockSize-1] = reg[aes.BlockSize-1]<<1 | c
			}
		}
		return out, true
	}
	return nil, false
}

func mysqlAESHandler(encrypt bool) func([]interface{}) (interface{}, error) {
	fn := "aes_decrypt"
	if encrypt {
		fn = "aes_encrypt"
	}
	return func(args []interface{}) (interface{}, error) {
		if len(args) < 2 || len(args) > 6 {
			return nil, fmt.Errorf("Incorrect parameter count in the call to native function '%s'", fn) //nolint:staticcheck // MySQL's message (1582)
		}
		keyBytes, mode, iv, err := mysqlAESArgs(fn, args)
		if err != nil {
			return nil, err
		}
		if args[0] == nil || args[1] == nil {
			return nil, nil
		}
		var kdf []interface{}
		if len(args) > 3 {
			kdf = args[3:]
		}
		key, err := mysqlAESKeyFor(ValueToStringKey(args[1]), keyBytes, kdf)
		if err != nil {
			return nil, err
		}
		out, ok := mysqlAESCrypt(encrypt, []byte(ValueToStringKey(args[0])), key, mode, iv)
		if !ok {
			return nil, nil
		}
		return string(out), nil
	}
}

// mysqlAESKeyFor derives the AES key: folded from the key string, or with
// a key derivation function named by the fourth argument (MySQL 8.0.30's
// my_kdf.cc): hkdf with an optional salt and info, or pbkdf2_hmac with an
// optional salt and iterations (1000 by default, 1000 to 65535, read by
// their leading integer), both over SHA-512 and as long as the mode's
// key. The name is case-sensitive (3235 otherwise); a NULL option or one
// of 256 bytes or more (iterations: 6) is 3238; other iterations 3236.
func mysqlAESKeyFor(key string, n int, kdf []interface{}) ([]byte, error) {
	if len(kdf) == 0 {
		return mysqlAESKeyOf(key, n), nil
	}
	opts := make([]string, len(kdf))
	for i, v := range kdf {
		limit := 256
		if i == 2 && v != nil && ValueToStringKey(kdf[0]) == "pbkdf2_hmac" {
			limit = 6
		}
		if v == nil || len(ValueToStringKey(v)) >= limit {
			return nil, fmt.Errorf("KDF option size is invalid, please provide valid size < %d bytes and not NULL", limit) //nolint:staticcheck // MySQL's message (3238)
		}
		opts[i] = ValueToStringKey(v)
	}
	text := func(i int) string {
		if i < len(opts) {
			return opts[i]
		}
		return ""
	}
	switch opts[0] {
	case "hkdf":
		return hkdf.Key(sha512.New, []byte(key), []byte(text(1)), text(2), n)
	case "pbkdf2_hmac":
		iterations := 1000
		if len(opts) > 2 {
			iterations = leadingIterations(opts[2])
			if iterations < 1000 || iterations > 65535 {
				return nil, errors.New("For KDF method pbkdf2_hmac iterations value less than 1000 or more than 65535 is not allowed due to security reasons. Please provide iterations >= 1000 and iterations < 65535") //nolint:staticcheck // MySQL's message (3236)
			}
		}
		return pbkdf2.Key(sha512.New, key, []byte(text(1)), iterations, n)
	}
	return nil, errors.New("KDF method name is not valid. Please use hkdf or pbkdf2_hmac method name")
}

// leadingIterations reads an iterations option as atoi does: spaces, a
// sign and the digits that follow (none: 0).
func leadingIterations(s string) int {
	s = strings.TrimLeft(s, " \t\n")
	neg := false
	if s != "" && (s[0] == '-' || s[0] == '+') {
		neg = s[0] == '-'
		s = s[1:]
	}
	n := 0
	for _, c := range s {
		if c < '0' || c > '9' || n > 1<<20 {
			break
		}
		n = n*10 + int(c-'0')
	}
	if neg {
		return -n
	}
	return n
}
