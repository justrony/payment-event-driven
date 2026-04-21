package models

type Pedido struct {
	ID    string `json:"id"`
	Email string `json:"email"`
	Valor int64  `json:"valor"`
}
