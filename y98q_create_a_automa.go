package main

import (
	"fmt"
	"log"
	"net/http"
	"time"

	"github.com/gorilla/websocket"
)

// Config holds the configuration for the security tool
type Config struct {
	Port         int
	SocketPath   string
	MonitorRules []MonitorRule
}

// MonitorRule defines a single rule for monitoring
type MonitorRule struct {
	Name     string
	Pattern  string
	Severity string
}

// SecurityTool holds the state of the security tool
type SecurityTool struct {
	Config   Config
	Ws       *websocket.Upgrader
	Clients  map[*websocket.Conn]bool
	Broadcast chan []byte
}

// NewSecurityTool creates a new instance of the security tool
func NewSecurityTool(config Config) *SecurityTool {
	return &SecurityTool{
		Config:   config,
		Ws:       &websocket.Upgrader{},
		Clients:  make(map[*websocket.Conn]bool),
		Broadcast: make(chan []byte),
	}
}

func (st *SecurityTool) Start() error {
	http.HandleFunc(st.Config.SocketPath, st.handleConnections)
	go st.handleMessages()
	log.Printf("Security tool listening on port %d", st.Config.Port)
	return http.ListenAndServe(fmt.Sprintf(":%d", st.Config.Port), nil)
}

func (st *SecurityTool) handleConnections(w http.ResponseWriter, r *http.Request) {
	ws, err := st.Ws.Upgrade(w, r, nil, 1024, 1024)
	if err != nil {
		log.Println(err)
		return
	}
	st.Clients[ws] = true

	for {
		_, message, err := ws.ReadMessage()
		if err != nil {
			log.Println(err)
			break
		}
		st.broadcast <- message
	}
}

func (st *SecurityTool) handleMessages() {
	for {
		select {
		case message := <-st.Broadcast:
			for client := range st.Clients {
				err := client.WriteMessage(websocket.TextMessage, message)
				if err != nil {
					log.Println(err)
					client.Close()
					delete(st.Clients, client)
				}
			}
		}
	}
}

func main() {
	config := Config{
		Port: 8080,
		SocketPath: "/ws",
		MonitorRules: []MonitorRule{
			{
				Name:     "Rule 1",
				Pattern:  "pattern1",
				Severity: "low",
			},
			{
				Name:     "Rule 2",
				Pattern:  "pattern2",
				Severity: "high",
			},
		},
	}

	st := NewSecurityTool(config)
	if err := st.Start(); err != nil {
		log.Fatal(err)
	}
}