

package main

import (
    "context"
    "fmt"
    "time"
    "github.com/Azure/azure-sdk-for-go/sdk/azidentity"
    "github.com/Azure/azure-sdk-for-go/sdk/messaging/azservicebus"
)

func main() {
    cred, err := azidentity.NewDefaultAzureCredential(nil)
    if err != nil {
        panic(err)
    }

    client, err := azservicebus.NewClient("sb-sample-queue.servicebus.windows.net", cred, nil)
    if err != nil {
        panic(err)
    }
    defer client.Close(context.Background())

    sender, err := client.NewSender("test-queue", nil)
    if err != nil {
        panic(err)
    }
    defer sender.Close(context.Background())

    err = sender.SendMessage(context.Background(), &azservicebus.Message{
        Body: []byte("Hello World! " + time.Now().Format("2006-01-02 15:04:05")),
    }, nil)
    if err != nil {
        panic(err)
    }

    receiver, err := client.NewReceiverForQueue("test-queue", &azservicebus.ReceiverOptions{
        ReceiveMode: azservicebus.ReceiveModePeekLock,
        //SubQueue:    azservicebus.SubQueueDeadLetter,
    })
    if err != nil {
        panic(err)
    }
    defer receiver.Close(context.Background())

    cancelContext, cancel := context.WithTimeout(context.Background(), 5*time.Second)
    defer cancel()

    messages, err := receiver.ReceiveMessages(cancelContext, 1, nil)
    if err != nil && err != context.DeadlineExceeded {
        panic(err)
    }

    if len(messages) > 0 {
        msg := messages[0]

        msgBody := string(msg.Body)
        fmt.Printf("Received message: %s\n", msgBody)

        err = receiver.RenewMessageLock(context.Background(), msg, nil)
        if err != nil {
            panic(err)
        }

        err = receiver.CompleteMessage(context.Background(), msg, nil)
        if err != nil {
            panic(err)
        }

        //err = receiver.AbandonMessage(context.Background(), msg, nil)
        //if err != nil {
        //    panic(err)
        //}

        //err = receiver.DeadLetterMessage(context.Background(), msg, &azservicebus.DeadLetterOptions{
        //    Reason:           to.Ptr("DLQ Reason"),
        //    ErrorDescription: to.Ptr("DQL Error Description"),
        //})
        //if err != nil {
        //    panic(err)
        //}
    } else {
        fmt.Println("No messages received")
    }
}