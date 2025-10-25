package main
import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"os"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

type TaskMessage struct {
	ExecutionID     string                 `json:"execution_id"`
	TaskID          string                 `json:"task_id"`
	TaskName        string                 `json:"task_name"`
	TaskType        string                 `json:"task_type"`
	Params          map[string]any         `json:"params"`
	CallbackBaseURL string                 `json:"callback_base_url"`
}

func mustEnv(k, def string) string { if v:=os.Getenv(k); v!="" { return v }; return def }

func main() {
	url := mustEnv("RABBITMQ_URL", "amqp://edw:edwpass@rabbitmq:5672/")
	conn, err := amqp.Dial(url)
	if err != nil { log.Fatalf("worker rmq dial: %v", err) }
	defer conn.Close()
	ch, err := conn.Channel(); if err != nil { log.Fatalf("channel: %v", err) }
	defer ch.Close()
	_, err = ch.QueueDeclare("edw.tasks", true, false, false, false, nil)
	if err != nil { log.Fatalf("declare: %v", err) }
	_ = ch.Qos(1,0,false)
	msgs, err := ch.Consume("edw.tasks", "", false, false, false, false, nil)
	if err != nil { log.Fatalf("consume: %v", err) }
	log.Println("worker consuming edw.tasks")
	for m := range msgs {
		var t TaskMessage
		if err := json.Unmarshal(m.Body, &t); err != nil { log.Printf("bad message: %v", err); m.Nack(false,false); continue }
		if err := handleTask(t); err != nil {
			log.Printf("task %s failed: %v", t.TaskID, err)
			_ = callback(t.CallbackBaseURL+"/tasks/"+t.TaskID+"/fail", map[string]string{"error": err.Error()})
			m.Ack(false)
			continue
		}
		_ = callback(t.CallbackBaseURL+"/tasks/"+t.TaskID+"/complete", map[string]any{"ok":true})
		m.Ack(false)
	}
}

func handleTask(t TaskMessage) error {
	switch t.TaskType {
	case "sleep":
		d := toInt(t.Params["duration_ms"]) ; if d <= 0 { d = 100 }
		time.Sleep(time.Duration(d) * time.Millisecond)
		return nil
	case "http":
		method, _ := t.Params["method"].(string); url, _ := t.Params["url"].(string)
		if method == "" { method = "GET" }
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second); defer cancel()
		req, _ := http.NewRequestWithContext(ctx, method, url, nil)
		resp, err := http.DefaultClient.Do(req)
		if err != nil { return err }
		defer resp.Body.Close()
		if resp.StatusCode >= 400 { return fmt.Errorf("http status %d", resp.StatusCode) }
		return nil
	default:
		return fmt.Errorf("unsupported type: %s", t.TaskType)
	}
}

func toInt(v any) int {
	switch x := v.(type) {
	case int: return x
	case int64: return int(x)
	case float64: return int(x)
	default: return 0
	}
}

func callback(url string, body any) error {
	b, _ := json.Marshal(body)
	req, _ := http.NewRequest("POST", url, bytes.NewReader(b))
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil { return err }
	defer resp.Body.Close()
	return nil
}
