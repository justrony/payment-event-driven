package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"time"

	"Payment/internal/models"

	"github.com/joho/godotenv"
	"github.com/labstack/echo/v4"
	"github.com/segmentio/kafka-go"
	"github.com/stripe/stripe-go/v76"
	"github.com/stripe/stripe-go/v76/paymentintent"
)

func main() {

	err := godotenv.Load()
	if err != nil {
		fmt.Println("Aviso: Erro ao carregar arquivo .env")
	}

	e := echo.New()

	stripe.Key = os.Getenv("STRIPE_SECRET_KEY")
	kafkaBroker := os.Getenv("KAFKA_BROKER")

	writer := &kafka.Writer{
		Addr:                   kafka.TCP(kafkaBroker),
		Topic:                  "vendas",
		Balancer:               &kafka.LeastBytes{},
		MaxAttempts:            10,
		WriteTimeout:           10 * time.Second,
		AllowAutoTopicCreation: true,
	}
	defer writer.Close()

	e.POST("/comprar", func(c echo.Context) error {
		fmt.Println("Recebendo nova requisição de compra...")

		params := &stripe.PaymentIntentParams{
			Amount:   stripe.Int64(5000),
			Currency: stripe.String(string(stripe.CurrencyBRL)),
		}
		pi, err := paymentintent.New(params)
		if err != nil {
			fmt.Printf("Erro no Stripe: %v\n", err)
			return c.String(http.StatusBadRequest, "Erro Stripe: "+err.Error())
		}
		fmt.Printf("Pagamento Stripe criado: %s\n", pi.ID)

		novoPedido := models.Pedido{
			ID:    pi.ID,
			Email: "cliente@exemplo.com",
			Valor: pi.Amount,
		}

		pedidoJSON, _ := json.Marshal(novoPedido)

		fmt.Println("Enviando mensagem para o Kafka...")
		err = writer.WriteMessages(context.Background(), kafka.Message{
			Value: pedidoJSON,
		})

		if err != nil {
			fmt.Printf("Erro no Kafka: %v\n", err)
			return c.String(http.StatusInternalServerError, "Erro Kafka: "+err.Error())
		}

		fmt.Println("Sucesso! Pedido enviado para o Kafka.")
		return c.JSON(http.StatusOK, novoPedido)
	})

	fmt.Println("Servidor API rodando em http://localhost:8080")
	e.Logger.Fatal(e.Start(":8080"))
}
