package config

import (
	"bytes"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"fmt"
	"os"
	"strings"
)

const (
	pemBlockStart        = "-----BEGIN "
	pemCertificateHeader = "CERTIFICATE"
)

// loadSecrets fills Credentials and RootCAs of every enabled cluster. Disabled clusters are
// skipped, so that the sample configuration loads on a machine without credentials.
func loadSecrets(files []fileCluster, clusters []Cluster) []string {
	var check checker
	for index := range files {
		if !files[index].Enabled {
			continue
		}
		field := indexPath("clusters", index)
		clusters[index].Credentials.username = readSecret(&check, field+".username_file", files[index].UsernameFile)
		clusters[index].Credentials.password = readSecret(&check, field+".password_file", files[index].PasswordFile)
		// Without verification the bundle is optional, but a bundle that is given must still be valid.
		if files[index].InsecureSkipVerify && files[index].CAFile == "" {
			continue
		}
		pool, err := readCertPool(files[index].CAFile)
		if err != nil {
			check.add(field+".ca_file", err.Error())
		}
		clusters[index].RootCAs = pool
	}
	return check.problems
}

func readSecret(check *checker, field, path string) string {
	data, err := os.ReadFile(path)
	if err != nil {
		check.add(field, fmt.Sprintf("cannot be read: %v", err))
		return ""
	}
	secret := trimLineEnd(string(data))
	if secret == "" {
		check.add(field, "must not be empty")
	}
	return secret
}

// trimLineEnd removes exactly one line end, because a further one could belong to the secret.
func trimLineEnd(value string) string {
	if trimmed, found := strings.CutSuffix(value, "\r\n"); found {
		return trimmed
	}
	return strings.TrimSuffix(value, "\n")
}

// readCertPool reads a PEM bundle strictly. pem.Decode alone is too forgiving: it skips text
// before a block and jumps over a malformed block to the next good one. So each block's start is
// checked first, and the number of blocks read must equal the number of blocks begun.
func readCertPool(path string) (*x509.CertPool, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("cannot be read: %v", err)
	}
	pool := x509.NewCertPool()
	rest := bytes.TrimSpace(data)
	if len(rest) == 0 {
		return nil, errors.New("must hold at least one certificate")
	}
	blocks := 0
	for len(rest) > 0 {
		blocks++
		if !bytes.HasPrefix(rest, []byte(pemBlockStart)) {
			return nil, fmt.Errorf("holds text that is not PEM before block %d", blocks)
		}
		certificate, remainder, err := nextCertificate(rest)
		if err != nil {
			return nil, fmt.Errorf("block %d %w", blocks, err)
		}
		pool.AddCert(certificate)
		rest = bytes.TrimSpace(remainder)
	}
	if bytes.Count(data, []byte(pemBlockStart)) != blocks {
		return nil, errors.New("holds a block that is not valid PEM")
	}
	return pool, nil
}

func nextCertificate(data []byte) (*x509.Certificate, []byte, error) {
	block, rest := pem.Decode(data)
	if block == nil {
		return nil, nil, errors.New("is not valid PEM")
	}
	if block.Type != pemCertificateHeader {
		return nil, nil, errors.New("is not a certificate")
	}
	certificate, err := x509.ParseCertificate(block.Bytes)
	if err != nil {
		return nil, nil, errors.New("cannot be parsed as a certificate")
	}
	return certificate, rest, nil
}
