package dto

type Ticket struct {
	ProcessID *string `json:"processId"`
}

type CreateReadToken struct {
	Name string `json:"name"`
}
