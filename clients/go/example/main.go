// Exercises the Go client against a running server: cd clients/go && go run ./example
package main

import (
	"context"
	"fmt"
	"log"
	"time"

	zs "github.com/paymaan73/z-strawberries/clients/go"
)

func main() {
	ctx := context.Background()
	client := zs.New("")

	job, err := client.Enqueue(ctx, zs.EnqueueRequest{
		Queue: "imports", Handler: "import_users",
		Payload: map[string]string{"count": "6", "delay_ms": "400"},
	})
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println("enqueued:", job.ID[:8], job.Status)
	time.Sleep(1200 * time.Millisecond)

	if err := client.Delete(ctx, job.ID); zs.IsConflict(err) {
		fmt.Println("delete while running:", err)
	}

	stopped, err := client.Stop(ctx, job.ID)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println("stopped:", stopped.Status)

	details, err := client.Job(ctx, job.ID)
	if err != nil {
		log.Fatal(err)
	}
	for _, s := range details.SideEffects {
		fmt.Printf("  #%d %s %s -> %s\n", s.Seq, s.Kind, s.Name, s.Undo)
	}

	subs, err := client.Publish(ctx, "user_signed_up", map[string]string{"email": "a@b.c", "app_id": "7"})
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println("published to:", subs)

	if _, err := client.Enqueue(ctx, zs.EnqueueRequest{Queue: "nope", Handler: "noop"}); zs.IsNotFound(err) {
		fmt.Println("unknown queue:", err)
	}
}
