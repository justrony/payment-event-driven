package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"

	"Payment/internal/models"

	"github.com/segmentio/kafka-go"
)

func main() {
	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers: []string{"localhost:9092"},
		Topic:   "vendas",
		GroupID: "processador-vendas",
	})

	fmt.Println("Aguardando vendas no Kafka...")

	for {
		m, err := reader.ReadMessage(context.Background())
		if err != nil {
			log.Printf("Erro ao ler: %v", err)
			continue
		}

		var pedido models.Pedido

		err = json.Unmarshal(m.Value, &pedido)
		if err != nil {
			log.Printf("Erro ao processar JSON: %v", err)
			continue
		}

		fmt.Printf("PEDIDO PROCESSADO\n   ID: %s\n   E-mail: %s\n   Valor: R$ %.2f\n\n",
			pedido.ID, pedido.Email, float64(pedido.Valor)/100)
	}
}
