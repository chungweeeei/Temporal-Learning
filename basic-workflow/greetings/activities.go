package greetings

import "fmt"

type Activities struct {
	Name     string
	Greeting string
}

func (a *Activities) GetGreeting() (string, error) {
	return a.Greeting, nil
}

func (a *Activities) GetName() (string, error) {
	return a.Name, nil
}

func (a *Activities) SayGreeting(greeting, name string) (string, error) {
	result := fmt.Sprintf("Greeting: %s %s!\n", greeting, name)
	return result, nil
}
