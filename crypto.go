package main

import (
	"crypto/cipher"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"io"

	"golang.org/x/crypto/chacha20poly1305"
)

var errInvalidCiphertext = errors.New("invalid or incomplete encrypted message")

type channelCipher struct {
	aead cipher.AEAD
}

func newChannelCipher(key []byte) (*channelCipher, error) {
	aead, err := chacha20poly1305.NewX(key)
	if err != nil {
		return nil, err
	}
	return &channelCipher{aead: aead}, nil
}

func (c *channelCipher) seal(message, context []byte) []byte {
	if c == nil {
		return message
	}
	nonceSize := c.aead.NonceSize()
	packet := make([]byte, nonceSize, nonceSize+c.aead.Overhead()+len(message))
	rand.Read(packet)
	return c.aead.Seal(packet, packet, message, context)
}

func (c *channelCipher) open(packet, context []byte) ([]byte, error) {
	if c == nil {
		return packet, nil
	}
	if len(packet) < c.aead.NonceSize()+c.aead.Overhead() {
		return nil, errInvalidCiphertext
	}
	nonce, data := packet[:c.aead.NonceSize()], packet[c.aead.NonceSize():]
	return c.aead.Open(data[:0], nonce, data, context)
}

// Each record authenticates its stream ID, position and final-record bit.
func streamContext(context string, id []byte) []byte {
	return append(append([]byte(context), id...), make([]byte, 9)...)
}

func (c *channelCipher) writeStream(dst io.Writer, src io.Reader, metadata []byte, context string) error {
	id := make([]byte, chacha20poly1305.NonceSizeX)
	rand.Read(id)
	if _, err := dst.Write(id); err != nil {
		return err
	}
	aad := streamContext(context, id)
	var sequence uint64
	writeRecord := func(data []byte, final bool) error {
		binary.BigEndian.PutUint64(aad[len(aad)-9:], sequence)
		sequence++
		var header [4]byte
		if final {
			aad[len(aad)-1] = 1
		}
		packet := c.seal(data, aad)
		binary.BigEndian.PutUint32(header[:], uint32(len(packet)))
		header[0] |= aad[len(aad)-1] << 7
		if _, err := dst.Write(header[:]); err != nil {
			return err
		}
		_, err := dst.Write(packet)
		return err
	}
	if err := writeRecord(metadata, false); err != nil {
		return err
	}
	buf := make([]byte, streamChunkSize)
	for {
		n, err := src.Read(buf)
		if n > 0 {
			if writeErr := writeRecord(buf[:n], false); writeErr != nil {
				return writeErr
			}
		}
		if err == io.EOF {
			return writeRecord(nil, true)
		}
		if err != nil {
			return err
		}
	}
}

type encryptedStream struct {
	source   io.Reader
	cipher   *channelCipher
	aad      []byte
	sequence uint64
	pending  []byte
	ended    bool
}

func (c *channelCipher) openStream(src io.Reader, context string) (*encryptedStream, error) {
	var id [chacha20poly1305.NonceSizeX]byte
	if _, err := io.ReadFull(src, id[:]); err != nil {
		return nil, errInvalidCiphertext
	}
	return &encryptedStream{source: src, cipher: c, aad: streamContext(context, id[:])}, nil
}

func (s *encryptedStream) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	if s.ended {
		return 0, io.EOF
	}
	if len(s.pending) == 0 {
		var header [4]byte
		if _, err := io.ReadFull(s.source, header[:]); err != nil {
			return 0, errInvalidCiphertext
		}
		final := header[0] >> 7
		header[0] &= 0x7f
		size := int(binary.BigEndian.Uint32(header[:]))
		overhead := s.cipher.aead.NonceSize() + s.cipher.aead.Overhead()
		if size < overhead || size > maxMetadata+4+overhead {
			return 0, errInvalidCiphertext
		}
		packet := make([]byte, size)
		if _, err := io.ReadFull(s.source, packet); err != nil {
			return 0, errInvalidCiphertext
		}
		binary.BigEndian.PutUint64(s.aad[len(s.aad)-9:], s.sequence)
		s.sequence++
		s.aad[len(s.aad)-1] = final
		message, err := s.cipher.open(packet, s.aad)
		if err != nil {
			return 0, errInvalidCiphertext
		}
		if final != 0 {
			var trailing [1]byte
			if n, err := io.ReadFull(s.source, trailing[:]); n != 0 || err != io.EOF || len(message) != 0 {
				return 0, errInvalidCiphertext
			}
			s.ended = true
			return 0, io.EOF
		}
		s.pending = message
	}
	n := copy(p, s.pending)
	s.pending = s.pending[n:]
	return n, nil
}
