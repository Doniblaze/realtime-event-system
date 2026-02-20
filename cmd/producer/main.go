package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"math/rand"
	"net/http"
	"time"
)

var (
	topics     = []string{"notifications", "events", "chat"}
	eventTypes = map[string][]string{
		"notifications": {"user.signup", "user.login", "user.logout", "payment.received", "order.shipped"},
		"events":        {"page.view", "button.click", "form.submit", "error.occurred", "session.start"},
		"chat":          {"message.sent", "message.read", "user.typing", "room.joined", "room.left"},
	}
	users = []string{"alice", "bob", "charlie", "dave", "eve", "frank", "grace", "henry"}
)

func main() {
	fmt.Println("=== Real-Time Event System — Producer Demo ===")
	fmt.Println("Publishing events to http://localhost:8080")
	fmt.Println()

	for i := 0; i < 50; i++ {
		topic := topics[rand.Intn(len(topics))]
		types := eventTypes[topic]
		eventType := types[rand.Intn(len(types))]
		user := users[rand.Intn(len(users))]

		payload := map[string]interface{}{
			"user_id":    user,
			"timestamp":  time.Now().UTC().Format(time.RFC3339),
			"session_id": fmt.Sprintf("sess_%d", rand.Intn(1000)),
		}

		body, _ := json.Marshal(map[string]interface{}{
			"topic":         topic,
			"type":          eventType,
			"partition_key": user,
			"payload":       payload,
		})

		resp, err := http.Post("http://localhost:8080/api/v1/events", "application/json", bytes.NewReader(body))
		if err != nil {
			fmt.Printf("  ✗ Failed: %s\n", err.Error())
			continue
		}

		var result map[string]interface{}
		json.NewDecoder(resp.Body).Decode(&result)
		resp.Body.Close()

		fmt.Printf("  → [%s] %s (key=%s) → %v\n", topic, eventType, user, result["event_id"])

		time.Sleep(100 * time.Millisecond)
	}

	fmt.Println()
	fmt.Println("Fetching stats...")

	resp, err := http.Get("http://localhost:8080/api/v1/stats")
	if err != nil {
		fmt.Printf("Failed to get stats: %s\n", err.Error())
		return
	}
	defer resp.Body.Close()

	var stats interface{}
	json.NewDecoder(resp.Body).Decode(&stats)
	pretty, _ := json.MarshalIndent(stats, "", "  ")
	fmt.Println(string(pretty))

	fmt.Println()
	fmt.Println("=== Producer demo complete ===")
}
