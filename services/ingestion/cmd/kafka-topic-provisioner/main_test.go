package main

import (
	"reflect"
	"testing"
)

func TestParseBrokers(t *testing.T) {
	got, err := parseBrokers("kafka:29092, kafka-2:29092")

	if err != nil {
		t.Fatalf("parseBrokers() error = %v", err)
	}

	want := []string{
		"kafka:29092",
		"kafka-2:29092",
	}

	if !reflect.DeepEqual(got, want) {
		t.Fatalf("brokers = %v, want %v", got, want)
	}
}

func TestParseBrokersRejectsInvalidAddresses(t *testing.T) {
	tests := []struct {
		name  string
		input string
	}{
		{"empty", ""},
		{"missing port", "kafka"},
		{"empty port", "kafka:"},
		{"invalid port", "kafka:abc"},
		{"zero port", "kafka:0"},
		{"out of range", "kafka:70000"},
		{"empty broker", "kafka:29092,"},
		{"duplicate broker", "kafka:29092,kafka:29092"},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			_, err := parseBrokers(test.input)

			if err == nil {
				t.Fatalf(
					"expected error for broker input %q",
					test.input,
				)
			}
		})
	}
}
