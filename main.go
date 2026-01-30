package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"os"
	"strings"
	"time"

	mqtt "github.com/eclipse/paho.mqtt.golang"
	"github.com/fabiankachlock/tapo-api/pkg/api"
	"github.com/fabiankachlock/tapo-api/pkg/api/request"
	"github.com/fabiankachlock/tapo-api/pkg/devices"
)

var (
	mqttBroker   = flag.String("mqtt_broker", "tcp://brun0-pi.lan:8090", "MQTT broker address")
	mqttPrefix   = flag.String("mqtt_topic", "github.com/BrunoTeixeira1996/tapop110tomqtt/", "MQTT topic prefix")
	mqttUsername = flag.String("mqtt_username", "", "MQTT username")
	mqttPassword = flag.String("mqtt_password", "", "MQTT password")
	tapoIp       = flag.String("tapo_ip", "192.168.50.7", "ip of the tapo plug")
	tapoEmail    = flag.String("tapo_email", "", "email of the tapo account")
	tapoPass     = flag.String("tapo_password", "", "password of the tapo account")
)

type tapoplug struct {
	client *api.ApiClient
	device *devices.TapoEnergyMonitoringPlug
	on     map[string]bool
}

func (tp *tapoplug) init() {
	var err error

	tp.client, err = api.NewClient(*tapoIp, *tapoEmail, *tapoPass)
	if err != nil {
		panic(err)
	}
	err = tp.client.Login()
	if err != nil {
		panic(err)
	}

	tp.device, err = devices.NewP110(*tapoIp, *tapoEmail, *tapoPass)
	if err != nil {
		panic(err)
	}
}

func (tp *tapoplug) setPowerup() error {
	if err := tp.device.On(); err != nil {
		return err
	}
	return nil
}

func (tp *tapoplug) setPowerdown() error {
	if err := tp.device.Off(); err != nil {
		return err
	}
	return nil
}

func (tp *tapoplug) getDeviceInfo() ([]byte, error) {
	info, err := tp.device.GetDeviceInfo()
	if err != nil {
		return nil, err
	}
	b, err := json.Marshal(info)
	if err != nil {
		return nil, err
	}
	return b, nil
}

func (tp *tapoplug) getCurrentPower() (uint64, error) {
	status, err := tp.device.GetCurrentPower()
	if err != nil {
		return 0, err
	}
	return status.CurrentPower, nil
}

func (tp *tapoplug) getDeviceUsage() ([]byte, error) {
	s, err := tp.device.GetDeviceUsage()
	if err != nil {
		return nil, err
	}

	b, err := json.Marshal(s)
	if err != nil {
		return nil, err
	}

	return b, nil
}

func (tp *tapoplug) getEnergyUsage(payload []byte) ([]byte, error) {
	var req struct {
		Start    uint64 `json:"start"`
		End      uint64 `json:"end"`
		Interval uint64 `json:"interval"`
	}
	if err := json.Unmarshal(payload, &req); err != nil {
		return nil, fmt.Errorf("invalid payload: %w", err)
	}

	params := request.GetEnergyDataParams{
		StartTimestamp: req.Start,
		EndTimestamp:   req.End,
		Interval:       req.Interval,
	}

	usage, err := tp.device.GetEnergyUsage(params)
	if err != nil {
		return nil, err
	}

	b, err := json.Marshal(usage)
	if err != nil {
		return nil, err
	}

	return b, nil
}

func (tp *tapoplug) commandMessageHandler(client mqtt.Client, m mqtt.Message) {
	topic := m.Topic()
	payload := m.Payload()

	// ignore our messages
	// if strings.Contains(topic, "/status/") {
	// 	return
	// }

	// only allow /set or /get commands
	if !strings.HasSuffix(topic, "/set") && !strings.HasSuffix(topic, "/get") {
		return
	}

	log.Printf("mqtt rx %s = %s", topic, string(payload))

	switch {
	case strings.HasSuffix(topic, "/set"):
		msg := strings.ToLower(strings.TrimSpace(string(payload)))
		switch msg {
		case "on":
			if err := tp.setPowerup(); err != nil {
				log.Printf("power on failed: %v", err)
				return
			}
			client.Publish(*mqttPrefix+"status/power", 0, true, "ON")
		case "off":
			if err := tp.setPowerdown(); err != nil {
				log.Printf("power off failed: %v", err)
				return
			}
			client.Publish(*mqttPrefix+"status/power", 0, true, "OFF")
		default:
			log.Printf("unknown set payload: %q", msg)
		}

	case strings.HasSuffix(topic, "/get"):
		var req struct {
			Type     string `json:"type"`
			Start    int64  `json:"start,omitempty"`
			End      int64  `json:"end,omitempty"`
			Interval int    `json:"interval,omitempty"`
		}

		if err := json.Unmarshal(payload, &req); err != nil {
			log.Printf("invalid JSON payload: %v", err)
			return
		}

		switch req.Type {
		case "current_power":
			power, err := tp.getCurrentPower()
			if err != nil {
				log.Printf("getCurrentPower failed: %v", err)
				return
			}
			client.Publish(*mqttPrefix+"status/current_power", 0, false, fmt.Sprintf("%d", power))

		case "device_info":
			info, err := tp.getDeviceInfo()
			if err != nil {
				log.Printf("getDeviceInfo failed: %v", err)
				return
			}
			client.Publish(*mqttPrefix+"status/device_info", 0, false, info)

		case "device_usage":
			usage, err := tp.getDeviceUsage()
			if err != nil {
				log.Printf("getDeviceUsage failed: %v", err)
				return
			}
			client.Publish(*mqttPrefix+"status/device_usage", 0, false, usage)

		case "energy_usage":
			usage, err := tp.getEnergyUsage(payload)
			if err != nil {
				log.Printf("getEnergyUsage failed: %v", err)
				return
			}
			client.Publish(*mqttPrefix+"status/energy_usage", 0, false, usage)

		default:
			log.Printf("unknown get type: %q", req.Type)
		}

	default:
		log.Printf("unknown topic: %s", topic)
	}
}

func subscribe(mqttClient mqtt.Client, topic string, hdl mqtt.MessageHandler) error {
	const qosAtMostOnce = 0
	log.Printf("Subscribing to %s", topic)
	token := mqttClient.Subscribe(topic, qosAtMostOnce, hdl)
	token.Wait()
	if err := token.Error(); err != nil {
		return fmt.Errorf("subscription failed: %v", err)
	}
	return nil
}

func run() error {
	tp := &tapoplug{
		on: make(map[string]bool),
	}

	tp.init()

	opts := mqtt.NewClientOptions().AddBroker(*mqttBroker)
	if *mqttUsername != "" && *mqttPassword != "" {
		log.Print("MQTT Username and password were provided")
	}
	opts.SetUsername(*mqttUsername)
	opts.SetPassword(*mqttPassword)

	clientID := "https://github.com/BrunoTeixeira1996/tapop1102mqtt"
	if hostname, err := os.Hostname(); err == nil {
		clientID += "@" + hostname
	}

	opts.SetClientID(clientID)
	opts.SetConnectRetry(true)
	opts.OnConnect = func(c mqtt.Client) {
		if err := subscribe(c, *mqttPrefix+"#", tp.commandMessageHandler); err != nil {
			log.Print(err)
		}
	}
	mqttClient := mqtt.NewClient(opts)
	if token := mqttClient.Connect(); token.Wait() && token.Error() != nil {
		return fmt.Errorf("MQTT connection failed: %v", token.Error())
	}

	// every 30 seconds publish currentPower and plug status (on/off)
	go func() {
		ticker := time.NewTicker(30 * time.Second)
		for range ticker.C {
			power, err := tp.getCurrentPower()
			if err != nil {
				log.Printf("Error in the 30 seconds publish mechanism for device current power: %v", err)
			} else {
				mqttClient.Publish(*mqttPrefix+"status/current_power", 0, false, fmt.Sprintf("%d", power))
			}

			info, err := tp.device.GetDeviceInfo()
			if err != nil {
				log.Printf("Error in the 30 seconds publish mechanism for device info: %v", err)
			} else {
				state := "OFF"
				if info.DeviceOn {
					state = "ON"
				}
				mqttClient.Publish(*mqttPrefix+"status/power", 0, true, state)
				// use "true" to retain the message so when we open the browser we know the latest message
			}
		}
	}()

	select {}
}

func main() {
	flag.Parse()
	if err := run(); err != nil {
		log.Fatal(err)
	}
}
