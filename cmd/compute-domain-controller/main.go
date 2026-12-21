/*
Copyright 2026 flytiger.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package main

import (
	"cmp"
	"flag"
	"fmt"
	"os"

	resourcev1alpha1 "github.com/flytiger-eco/dra-driver-for-sail/api/resource/v1alpha1"
	"github.com/flytiger-eco/dra-driver-for-sail/pkg/constants"
	drivercontroller "github.com/flytiger-eco/dra-driver-for-sail/pkg/controller"
	"github.com/flytiger-eco/dra-driver-for-sail/pkg/observability"

	corev1 "k8s.io/api/core/v1"
	resourceapi "k8s.io/api/resource/v1"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	"k8s.io/klog/v2"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
	"sigs.k8s.io/controller-runtime/pkg/metrics/server"
)

const controllerUserAgent = "compute-domain-controller"

func main() {
	if len(os.Args) > 1 {
		switch os.Args[1] {
		case "log-level":
			if err := runLogLevelCommand(os.Args[2:], os.Stdout); err != nil {
				fmt.Fprintf(os.Stderr, "log-level: %v\n", err)
				os.Exit(2)
			}
			return
		case "channel-view":
			if err := runChannelViewCommand(os.Args[2:], os.Stdout); err != nil {
				fmt.Fprintf(os.Stderr, "channel-view: %v\n", err)
				os.Exit(2)
			}
			return
		}
	}

	defaultProfileNamespace := os.Getenv("POD_NAMESPACE")
	if defaultProfileNamespace == "" {
		defaultProfileNamespace = constants.DefaultProfileNamespace
	}

	options := controllerOptions{}
	klog.InitFlags(nil)
	options.addFlags(flag.CommandLine, defaultProfileNamespace)
	flag.Parse()
	must(options.validate(), "validate controller options")
	cliqueLabel, err := constants.ResolveCliqueLabel(os.Getenv(constants.CliqueLabelEnv))
	must(err, "validate clique label")

	ctrl.SetLogger(klog.NewKlogr())

	scheme := runtime.NewScheme()
	must(clientgoscheme.AddToScheme(scheme), "register Kubernetes scheme")
	must(resourceapi.AddToScheme(scheme), "register resource.k8s.io scheme")
	must(resourcev1alpha1.AddToScheme(scheme), "register ComputeDomain scheme")

	restConfig, err := controllerConfig()
	must(err, "create Kubernetes configuration")

	manager, err := ctrl.NewManager(restConfig, options.managerOptions(scheme))
	must(err, "create controller manager")

	observer := &observability.EventObserver{
		Recorder: manager.GetEventRecorder("compute-domain-controller"),
	}

	reconciler := &drivercontroller.ComputeDomainReconciler{
		Client:                  manager.GetClient(),
		APIReader:               manager.GetAPIReader(),
		Scheme:                  manager.GetScheme(),
		ProfileNamespace:        options.profileNamespace,
		ProfileName:             options.profileName,
		CliqueLabel:             cliqueLabel,
		Observer:                observer,
		ChannelSchedulerWorkers: options.channelSchedulerWorkers,
	}
	must(reconciler.SetupWithManager(manager), "set up ComputeDomain controller")
	// Each replica serves diagnostics on its own socket, including followers.
	controlServer, err := observability.NewControlServer(
		observability.DefaultControlSocket,
		flag.CommandLine,
		ctrl.Log.WithName("diagnostic-control"),
		reconciler,
	)
	must(err, "set up diagnostic control socket")
	must(manager.Add(observability.ControlRunnable{Server: controlServer}), "add diagnostic control socket")
	must(manager.AddHealthzCheck("healthz", healthz.Ping), "add health check")
	must(manager.AddReadyzCheck("readyz", healthz.Ping), "add readiness check")

	klog.InfoS("starting compute-domain-controller", "channelSchedulerWorkers", options.channelSchedulerWorkers)
	must(manager.Start(ctrl.SetupSignalHandler()), "run controller manager")
}

type controllerOptions struct {
	metricsAddress          string
	probeAddress            string
	pprofEnabled            bool
	leaderElection          bool
	profileNamespace        string
	profileName             string
	channelSchedulerWorkers int
}

func (o *controllerOptions) addFlags(fs *flag.FlagSet, defaultProfileNamespace string) {
	fs.StringVar(&o.metricsAddress, "metrics-bind-address", ":8080", "Address for the controller metrics endpoint.")
	fs.StringVar(&o.probeAddress, "health-probe-bind-address", ":8081", "Address for health probes.")
	fs.BoolVar(&o.pprofEnabled, "pprof", false, "Enable pprof on 127.0.0.1:6060.")
	fs.BoolVar(&o.leaderElection, "leader-elect", true, "Enable leader election.")
	fs.StringVar(&o.profileNamespace, "profile-namespace", defaultProfileNamespace, "Namespace containing the ComputeDomainProfile ConfigMap.")
	fs.StringVar(&o.profileName, "profile-name", constants.DefaultProfileName, "Name of the ComputeDomainProfile ConfigMap.")
	fs.IntVar(&o.channelSchedulerWorkers, "channel-scheduler-workers", drivercontroller.DefaultChannelSchedulerWorkers, "Maximum number of concurrent channel scheduler reconciles.")
}

func (o controllerOptions) validate() error {
	if o.channelSchedulerWorkers <= 0 {
		return fmt.Errorf("--channel-scheduler-workers must be greater than zero, got %d", o.channelSchedulerWorkers)
	}
	return nil
}

func (o controllerOptions) managerOptions(scheme *runtime.Scheme) ctrl.Options {
	options := ctrl.Options{
		Scheme: scheme,
		Cache: cache.Options{ByObject: map[client.Object]cache.ByObject{
			&corev1.ConfigMap{}: {
				Namespaces: map[string]cache.Config{cmp.Or(o.profileNamespace, constants.DefaultProfileNamespace): {}},
				Field:      fields.OneTermEqualSelector("metadata.name", cmp.Or(o.profileName, constants.DefaultProfileName)),
			},
		}},
		Metrics: server.Options{
			BindAddress: o.metricsAddress,
		},
		HealthProbeBindAddress: o.probeAddress,
		LeaderElection:         o.leaderElection,
		LeaderElectionID:       "compute-domain-controller." + resourcev1alpha1.GroupName,
	}
	if o.pprofEnabled {
		// The manager serves pprof before cache sync and leader election, so
		// profiles remain available while controller startup is blocked.
		options.PprofBindAddress = "127.0.0.1:6060"
	}
	return options
}

func controllerConfig() (*rest.Config, error) {
	config, err := ctrl.GetConfig()
	if err != nil {
		return nil, fmt.Errorf("load standard Kubernetes configuration: %w", err)
	}
	config.UserAgent = controllerUserAgent
	return config, nil
}

func must(err error, action string) {
	if err == nil {
		return
	}
	klog.ErrorS(err, action)
	os.Exit(1)
}
