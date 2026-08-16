package main

import (
	"encoding/binary"
	"errors"
	"log"
	"net"
	"net/http"
	"net/netip"
	"os"
	"strings"
	"sync/atomic"
)

func main() {
	host := strings.ToLower(strings.TrimSpace(os.Getenv("DNS_HOST")))
	answer, err := netip.ParseAddr(strings.TrimSpace(os.Getenv("ANSWER_IP")))
	if host == "" || err != nil || !answer.Is4() {
		log.Fatal("DNS_HOST and IPv4 ANSWER_IP are required")
	}

	server := &dnsServer{host: host, answer: answer}
	server.enabled.Store(true)

	httpMux := http.NewServeMux()
	httpMux.HandleFunc("/disable", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		server.enabled.Store(false)
		w.WriteHeader(http.StatusNoContent)
	})
	httpMux.HandleFunc("/enable", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		server.enabled.Store(true)
		w.WriteHeader(http.StatusNoContent)
	})

	go func() {
		if err := http.ListenAndServe(":8080", httpMux); err != nil {
			log.Fatal(err)
		}
	}()

	packetConn, err := net.ListenPacket("udp", ":53")
	if err != nil {
		log.Fatal(err)
	}
	defer packetConn.Close()

	buffer := make([]byte, 512)
	for {
		size, addr, err := packetConn.ReadFrom(buffer)
		if err != nil {
			log.Fatal(err)
		}
		response, err := server.respond(buffer[:size])
		if err != nil {
			continue
		}
		if _, err := packetConn.WriteTo(response, addr); err != nil {
			log.Fatal(err)
		}
	}
}

type dnsServer struct {
	host    string
	answer  netip.Addr
	enabled atomic.Bool
}

func (s *dnsServer) respond(query []byte) ([]byte, error) {
	if len(query) < 12 {
		return nil, errors.New("short dns message")
	}
	question, offset, err := parseQuestion(query)
	if err != nil {
		return nil, err
	}
	response := make([]byte, 12)
	copy(response[:2], query[:2])
	response[2] = 0x81
	response[3] = 0x80
	binary.BigEndian.PutUint16(response[4:6], 1)
	binary.BigEndian.PutUint16(response[8:10], 0)
	binary.BigEndian.PutUint16(response[10:12], 0)
	response = append(response, query[12:offset]...)

	name := strings.ToLower(question.name)
	if !s.enabled.Load() && name == s.host {
		response[3] = 0x83
		return response, nil
	}
	if name != s.host {
		response[3] = 0x83
		return response, nil
	}
	if question.qclass != 1 {
		return response, nil
	}
	if question.qtype != 1 {
		return response, nil
	}

	binary.BigEndian.PutUint16(response[6:8], 1)
	response = append(response,
		0xc0, 0x0c,
		0x00, 0x01,
		0x00, 0x01,
		0x00, 0x00, 0x00, 0x01,
		0x00, 0x04,
	)
	response = append(response, s.answer.AsSlice()...)
	return response, nil
}

type dnsQuestion struct {
	name   string
	qtype  uint16
	qclass uint16
}

func parseQuestion(message []byte) (dnsQuestion, int, error) {
	var labels []string
	offset := 12
	for {
		if offset >= len(message) {
			return dnsQuestion{}, 0, errors.New("name exceeds message")
		}
		length := int(message[offset])
		offset++
		if length == 0 {
			break
		}
		if offset+length > len(message) {
			return dnsQuestion{}, 0, errors.New("label exceeds message")
		}
		labels = append(labels, string(message[offset:offset+length]))
		offset += length
	}
	if offset+4 > len(message) {
		return dnsQuestion{}, 0, errors.New("missing question trailer")
	}
	question := dnsQuestion{
		name:   strings.Join(labels, "."),
		qtype:  binary.BigEndian.Uint16(message[offset : offset+2]),
		qclass: binary.BigEndian.Uint16(message[offset+2 : offset+4]),
	}
	return question, offset + 4, nil
}
