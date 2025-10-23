package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"

	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/tools/clientcmd"
)

type IpvsAdm struct {
	serviceIp string
	services  *map[int]*Service
}

// IPVS service
type Service struct {
	port    int
	servers *map[string]Server
}

// IPVS server
type Server struct {
	ip   string
	port int
}

func main() {
	if len(os.Args) <= 1 {
		fmt.Printf("Usage: %s SERVICE\n", os.Args[0])
		os.Exit(1)
	}

	serviceIp := os.Args[1]
	kubeconfig := flag.String("", filepath.Join(
		homeDir(), ".kube", "config"), "Path to kubeconfig file")
	flag.Parse()

	config, err := clientcmd.BuildConfigFromFlags("", *kubeconfig)
	if err != nil {
		panic(err)
	}

	clientset, err := kubernetes.NewForConfig(config)
	if err != nil {
		panic(err)
	}

	ipvs := IpvsAdm{
		serviceIp: serviceIp,
		services:  &map[int]*Service{},
	}
	err = ipvs.init()
	if err != nil {
		panic(err)
	}

	nodes, err := clientset.CoreV1().Nodes().List(context.Background(), metav1.ListOptions{})
	if err != nil {
		panic(err)
	}

	ipvs.firstSync(nodes)

	factory := informers.NewSharedInformerFactory(clientset, 0)

	nodeInformer := factory.Core().V1().Nodes().Informer()

	_, err = nodeInformer.AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc: func(obj any) {
			node := obj.(*v1.Node)
			ipvs.maybeAddNode(node, 30080, 80, false)
		},
		UpdateFunc: func(oldObj, newObj any) {
			newNode := newObj.(*v1.Node)
			ipvs.maybeAddNode(newNode, 30080, 80, true)
		},
		DeleteFunc: func(obj any) {
			node := obj.(*v1.Node)
			ipvs.removeRealServer(node, 30080, 80)
		},
	})
	if err != nil {
		panic(err)
	}

	stop := make(chan struct{})
	defer close(stop)

	fmt.Println("starting watcher...")
	factory.Start(stop)

	if !cache.WaitForCacheSync(stop, nodeInformer.HasSynced) {
		panic("timed out waiting for caches to sync")
	}

	select {}
}

func findNodeAddress(node *v1.Node) (*string, bool) {
	for _, addr := range node.Status.Addresses {
		if addr.Type == "InternalIP" {
			return &addr.Address, true
		}
	}

	return nil, false
}

func (i *IpvsAdm) firstSync(nodes *v1.NodeList) {
	clusterAddresses := map[Server]bool{}
	for _, node := range nodes.Items {
		if len(node.Spec.Taints) > 0 {
			continue
		}

		addr, ok := findNodeAddress(&node)
		if !ok {
			continue
		}

		clusterAddresses[Server{
			ip:   *addr,
			port: 30080,
		}] = true

		i.addRealServer(&node, 30080, 80)
	}

	// remove servers that are registered in IPVS but not in the cluster anymore
	for _, existingService := range *i.services {
		for _, existingServer := range *existingService.servers {
			_, ok := clusterAddresses[existingServer]
			if !ok {
				i.internalRemoveRealServer(existingServer, existingService.port)
			}
		}
	}
}

func (i *IpvsAdm) loadRunningServices() error {
	proc := exec.Command(
		"ipvsadm",
		"--save",
		"--numeric",
	)

	output, err := proc.Output()
	if err != nil {
		return err
	}

	stdout := string(output)
	for line := range strings.SplitSeq(stdout, "\n") {
		if line == "" {
			continue
		}

		args := strings.Split(line, " ")
		if len(args) == 0 {
			continue
		}

		command := args[0]
		if command != "-A" && command != "-a" {
			continue
		}

		if len(args) < 3 {
			continue
		}

		serviceAddr := args[2]
		params := strings.Split(serviceAddr, ":")
		if len(params) != 2 {
			continue
		}

		port, err := strconv.Atoi(params[1])
		if err != nil {
			continue
		}

		service, ok := (*i.services)[port]
		if !ok {
			service = &Service{
				port:    port,
				servers: &map[string]Server{},
			}

			(*i.services)[port] = service
		}

		if command == "-a" {
			if len(args) < 5 {
				continue
			}

			serverAddr := args[4]
			_, ok := (*service.servers)[serverAddr]
			if !ok {
				params = strings.Split(serverAddr, ":")
				if len(params) != 2 {
					continue
				}

				port, err = strconv.Atoi(params[1])
				if err != nil {
					continue
				}

				server := Server{
					port: port,
					ip:   params[0],
				}
				(*service.servers)[serverAddr] = server
			}
		}
	}

	return nil
}

func (i *IpvsAdm) init() error {
	err := i.loadRunningServices()
	if err != nil {
		return err
	}

	for _, service := range *i.services {
		fmt.Printf("service=%+v\n", service)
		for _, server := range *service.servers {
			fmt.Printf("server=%+v\n", server)
		}
	}

	service := fmt.Sprintf("%s:%d", i.serviceIp, 80)
	proc := exec.Command(
		"ipvsadm",
		"--add-service",
		"--tcp-service",
		service,
		"--scheduler",
		"wlc",
	)

	err = proc.Run()
	if err != nil {
		if proc.ProcessState.ExitCode() == 255 {
			fmt.Printf(
				"service already exists: err=%s, service=%s\n",
				err,
				service,
			)
		} else {
			return err
		}
	}

	return nil
}

func (i *IpvsAdm) internalRemoveRealServer(server Server, servicePort int) {
	service := fmt.Sprintf("%s:%d", i.serviceIp, servicePort)
	serverAddr := fmt.Sprintf("%s:%d", server.ip, server.port)
	proc := exec.Command(
		"ipvsadm",
		"--delete-server",
		"--tcp-service",
		service,
		"--real-server",
		serverAddr,
	)

	err := proc.Run()
	if err != nil {
		if proc.ProcessState.ExitCode() == 255 {
			fmt.Printf(
				"server already removed: err=%s, server=%+v\n",
				err,
				server,
			)
		} else {
			fmt.Printf("failed to remove server: err=%s, server=%+v\n", err, server)
			return
		}
	}
}

func (i *IpvsAdm) removeRealServer(node *v1.Node, port int, servicePort int) {
	addr, ok := findNodeAddress(node)
	if !ok {
		fmt.Printf("node does not have a valid address: %s\n", node.Name)
		return
	}

	i.internalRemoveRealServer(Server{
		ip:   *addr,
		port: port,
	}, servicePort)
}

func (i *IpvsAdm) addRealServer(node *v1.Node, port int, servicePort int) {
	addr, ok := findNodeAddress(node)
	if !ok {
		fmt.Printf("node does not have a valid address: %s", node.Name)
		return
	}

	service := fmt.Sprintf("%s:%d", i.serviceIp, servicePort)
	server := fmt.Sprintf("%s:%d", *addr, port)
	proc := exec.Command(
		"ipvsadm",
		"--add-server",
		"--tcp-service",
		service,
		"--real-server",
		server,
		"--masquerading",
	)

	err := proc.Run()
	if err != nil {
		if proc.ProcessState.ExitCode() == 255 {
			fmt.Printf(
				"server already exists: err=%s, node=%s, server=%s\n",
				err,
				node.Name,
				server,
			)
		} else {
			fmt.Printf("failed to add server: err=%s, node=%s, server=%s\n", err, node.Name, server)
			return
		}
	}
}

func (i *IpvsAdm) maybeAddNode(node *v1.Node, port int, servicePort int, removeIfTainted bool) {
	if len(node.Spec.Taints) == 0 {
		i.addRealServer(node, port, servicePort)
	} else if len(node.Spec.Taints) > 0 && removeIfTainted {
		i.removeRealServer(node, port, servicePort)
	}
}

func homeDir() string {
	if h := os.Getenv("HOME"); h != "" {
		return h
	}
	return "/root"
}
