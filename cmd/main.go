/*
Copyright 2026.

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
	"context"
	"crypto/tls"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"syscall"
	"time"

	// Import all Kubernetes client auth plugins (e.g. Azure, GCP, OIDC, etc.)
	// to ensure that exec-entrypoint and run can make use of them.
	_ "k8s.io/client-go/plugin/pkg/client/auth"

	velerov1api "github.com/velero-io/velero/pkg/apis/velero/v1"
	velerov2alpha1api "github.com/velero-io/velero/pkg/apis/velero/v2alpha1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	"k8s.io/client-go/kubernetes"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	kubevirtbackupv1alpha1 "kubevirt.io/api/backup/v1alpha1"
	kubevirtcorev1 "kubevirt.io/api/core/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	"sigs.k8s.io/controller-runtime/pkg/metrics/filters"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"
	"sigs.k8s.io/controller-runtime/pkg/webhook"

	"github.com/migtools/kubevirt-datamover-controller/internal/controller"
	"github.com/migtools/kubevirt-datamover-controller/internal/tlsprofile"
	"github.com/migtools/kubevirt-datamover-controller/pkg/common"
	"github.com/migtools/kubevirt-datamover-controller/pkg/downloader"
	"github.com/migtools/kubevirt-datamover-controller/pkg/uploader"
	// +kubebuilder:scaffold:imports
)

var (
	scheme   = runtime.NewScheme()
	setupLog = ctrl.Log.WithName("setup")
)

func init() {
	utilruntime.Must(clientgoscheme.AddToScheme(scheme))
	utilruntime.Must(velerov1api.AddToScheme(scheme))
	utilruntime.Must(velerov2alpha1api.AddToScheme(scheme))
	utilruntime.Must(kubevirtcorev1.AddToScheme(scheme))
	utilruntime.Must(kubevirtbackupv1alpha1.AddToScheme(scheme))

	// +kubebuilder:scaffold:scheme
}

// nolint:gocyclo
func main() {
	// Check for subcommand dispatch before parsing flags
	if len(os.Args) > 1 && os.Args[1] == "upload" {
		// Run uploader mode. Signal-aware so SIGTERM (e.g. pod deletion/eviction
		// mid-upload) reaches in-flight work instead of the process just dying.
		ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
		defer stop()
		uploadLogger := zap.New(zap.UseDevMode(false)).WithName("uploader")
		if err := uploader.Run(ctx, uploadLogger); err != nil {
			fmt.Fprintf(os.Stderr, "Error: %v\n", err)
			os.Exit(1)
		}
		return
	}
	if len(os.Args) > 1 && os.Args[1] == "download" {
		// Run downloader mode. Signal-aware for the same reason as upload above.
		ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
		defer stop()
		downloadLogger := zap.New(zap.UseDevMode(false)).WithName("downloader")
		if err := downloader.Run(ctx, downloadLogger); err != nil {
			fmt.Fprintf(os.Stderr, "Error: %v\n", err)
			os.Exit(1)
		}
		return
	}

	var metricsAddr string
	var metricsCertPath, metricsCertName, metricsCertKey string
	var webhookCertPath, webhookCertName, webhookCertKey string
	var enableLeaderElection bool
	var probeAddr string
	var secureMetrics bool
	var enableHTTP2 bool
	var tlsMinVersion, tlsCipherSuites, tlsCurvePreferences string
	var maxConcurrentReconciles int
	var datamoverImage string
	var datamoverImagePullPolicy string
	var oadpNamespace string
	var maxIncrementalBackups int
	var maxConcurrentDataMovers int
	var staleDataUploadThreshold time.Duration
	var tlsOpts []func(*tls.Config)
	flag.StringVar(&metricsAddr, "metrics-bind-address", "0", "The address the metrics endpoint binds to. "+
		"Use :8443 for HTTPS or :8080 for HTTP, or leave as 0 to disable the metrics service.")
	flag.StringVar(&probeAddr, "health-probe-bind-address", ":8081", "The address the probe endpoint binds to.")
	flag.BoolVar(&enableLeaderElection, "leader-elect", false,
		"Enable leader election for controller manager. "+
			"Enabling this will ensure there is only one active controller manager.")
	flag.BoolVar(&secureMetrics, "metrics-secure", true,
		"If set, the metrics endpoint is served securely via HTTPS. Use --metrics-secure=false to use HTTP instead.")
	flag.StringVar(&webhookCertPath, "webhook-cert-path", "", "The directory that contains the webhook certificate.")
	flag.StringVar(&webhookCertName, "webhook-cert-name", "tls.crt", "The name of the webhook certificate file.")
	flag.StringVar(&webhookCertKey, "webhook-cert-key", "tls.key", "The name of the webhook key file.")
	flag.StringVar(&metricsCertPath, "metrics-cert-path", "",
		"The directory that contains the metrics server certificate.")
	flag.StringVar(&metricsCertName, "metrics-cert-name", "tls.crt", "The name of the metrics server certificate file.")
	flag.StringVar(&metricsCertKey, "metrics-cert-key", "tls.key", "The name of the metrics server key file.")
	flag.BoolVar(&enableHTTP2, "enable-http2", false,
		"If set, HTTP/2 will be enabled for the metrics and webhook servers")
	flag.StringVar(&tlsMinVersion, "tls-min-version", "",
		"Minimum TLS version for the metrics and webhook servers (e.g. VersionTLS12). "+
			"Set by the OADP operator from the cluster TLSSecurityProfile.")
	flag.StringVar(&tlsCipherSuites, "tls-cipher-suites", "",
		"Comma-separated TLS cipher suites (OpenSSL names, e.g. ECDHE-RSA-AES128-GCM-SHA256) "+
			"for the metrics and webhook servers. Set by the OADP operator.")
	flag.StringVar(&tlsCurvePreferences, "tls-curve-preferences", "",
		"Comma-separated TLS groups (e.g. X25519MLKEM768,X25519,secp256r1) for the metrics and "+
			"webhook servers. Set by the OADP operator from the cluster TLSSecurityProfile.")
	flag.IntVar(&maxConcurrentReconciles, "max-concurrent-reconciles", 3,
		"Maximum number of concurrent reconciles for the KubeVirt DataUpload and DataDownload controllers")
	flag.StringVar(&datamoverImage, "datamover-image", common.DefaultDatamoverImage,
		"Image to use for datamover pods")
	flag.StringVar(&datamoverImagePullPolicy, "datamover-image-pull-policy", "Always",
		"Image pull policy for datamover pods (Always, IfNotPresent, Never)")
	flag.StringVar(&oadpNamespace, "oadp-namespace", common.DefaultOADPNamespace,
		"Namespace where OADP/Velero resources are located. Defaults to $"+common.EnvWatchNamespace+
			" when set, otherwise "+common.DefaultOADPNamespace+". DataUploads and DataDownloads "+
			"outside this namespace are ignored.")
	flag.IntVar(&maxIncrementalBackups, "max-incremental-backups", 0,
		"Maximum number of incremental backups per VM before forcing a full backup (0 = unlimited)")
	flag.IntVar(&maxConcurrentDataMovers, "max-concurrent-data-movers", common.DefaultMaxConcurrentDataMovers,
		"Maximum number of active DataUploads or DataDownloads (per-controller; "+
			"Accepted/Prepared/InProgress) allowed concurrently (0 = unlimited)")
	flag.DurationVar(&staleDataUploadThreshold, "stale-dataupload-threshold",
		common.DefaultStaleDataUploadThreshold,
		"Duration after which a stale DataUpload stops blocking younger ones for the same VM")
	opts := zap.Options{
		Development: true,
	}
	opts.BindFlags(flag.CommandLine)
	flag.Parse()

	oadpNamespaceFlagSet := false
	flag.Visit(func(f *flag.Flag) {
		if f.Name == "oadp-namespace" {
			oadpNamespaceFlagSet = true
		}
	})
	resolvedNamespace, err := common.ResolveOADPNamespace(oadpNamespace, oadpNamespaceFlagSet,
		os.Getenv(common.EnvWatchNamespace))
	if err != nil {
		fmt.Fprintf(os.Stderr, "invalid OADP namespace: %v\n", err)
		os.Exit(1)
	}
	oadpNamespace = resolvedNamespace

	if maxIncrementalBackups < 0 {
		fmt.Fprintln(os.Stderr, "--max-incremental-backups must be >= 0")
		os.Exit(1)
	}

	if maxConcurrentDataMovers < 0 {
		fmt.Fprintln(os.Stderr, "--max-concurrent-data-movers must be >= 0")
		os.Exit(1)
	}

	switch corev1.PullPolicy(datamoverImagePullPolicy) {
	case corev1.PullAlways, corev1.PullIfNotPresent, corev1.PullNever:
	default:
		fmt.Fprintf(os.Stderr, "--datamover-image-pull-policy must be one of Always, IfNotPresent, Never (got %q)\n",
			datamoverImagePullPolicy)
		os.Exit(1)
	}

	// Allow DATAMOVER_IMAGE env var to override the default
	// This enables kustomize to set the image via environment variable
	if envImage := os.Getenv("DATAMOVER_IMAGE"); envImage != "" && datamoverImage == common.DefaultDatamoverImage {
		datamoverImage = envImage
	}

	ctrl.SetLogger(zap.New(zap.UseFlagOptions(&opts)))
	setupLog.Info("Watching DataUploads and DataDownloads only in the OADP namespace", "namespace", oadpNamespace)

	// if the enable-http2 flag is false (the default), http/2 should be disabled
	// due to its vulnerabilities. More specifically, disabling http/2 will
	// prevent from being vulnerable to the HTTP/2 Stream Cancellation and
	// Rapid Reset CVEs. For more information see:
	// - https://github.com/advisories/GHSA-qppj-fm5r-hxr3
	// - https://github.com/advisories/GHSA-4374-p667-p6c8
	disableHTTP2 := func(c *tls.Config) {
		setupLog.Info("disabling http/2")
		c.NextProtos = []string{"http/1.1"}
	}

	if !enableHTTP2 {
		tlsOpts = append(tlsOpts, disableHTTP2)
	}

	// Enforce the cluster TLS security profile supplied by the managing OADP
	// operator (minimum version, cipher suites, and curve/group preferences
	// including the post-quantum X25519MLKEM768 hybrid) on the metrics and
	// webhook servers. Empty flags leave controller-runtime defaults in place.
	profileTLSOpt, unsupportedTLS, err := tlsprofile.Option(tlsMinVersion, tlsCipherSuites, tlsCurvePreferences)
	if err != nil {
		setupLog.Error(err, "invalid TLS profile flags")
		os.Exit(1)
	}
	if len(unsupportedTLS) > 0 {
		setupLog.Info("TLS profile contains entries unsupported by Go; they will be ignored",
			"unsupported", unsupportedTLS)
	}
	if profileTLSOpt != nil {
		tlsOpts = append(tlsOpts, profileTLSOpt)
	}

	// Initial webhook TLS options
	webhookTLSOpts := tlsOpts
	webhookServerOptions := webhook.Options{
		TLSOpts: webhookTLSOpts,
	}

	if len(webhookCertPath) > 0 {
		setupLog.Info("Initializing webhook certificate watcher using provided certificates",
			"webhook-cert-path", webhookCertPath, "webhook-cert-name", webhookCertName, "webhook-cert-key", webhookCertKey)

		webhookServerOptions.CertDir = webhookCertPath
		webhookServerOptions.CertName = webhookCertName
		webhookServerOptions.KeyName = webhookCertKey
	}

	webhookServer := webhook.NewServer(webhookServerOptions)

	// Metrics endpoint is enabled in 'config/default/kustomization.yaml'. The Metrics options configure the server.
	// More info:
	// - https://pkg.go.dev/sigs.k8s.io/controller-runtime@v0.23.0/pkg/metrics/server
	// - https://book.kubebuilder.io/reference/metrics.html
	metricsServerOptions := metricsserver.Options{
		BindAddress:   metricsAddr,
		SecureServing: secureMetrics,
		TLSOpts:       tlsOpts,
	}

	if secureMetrics {
		// FilterProvider is used to protect the metrics endpoint with authn/authz.
		// These configurations ensure that only authorized users and service accounts
		// can access the metrics endpoint. The RBAC are configured in 'config/rbac/kustomization.yaml'. More info:
		// https://pkg.go.dev/sigs.k8s.io/controller-runtime@v0.23.0/pkg/metrics/filters#WithAuthenticationAndAuthorization
		metricsServerOptions.FilterProvider = filters.WithAuthenticationAndAuthorization
	}

	// If the certificate is not specified, controller-runtime will automatically
	// generate self-signed certificates for the metrics server. While convenient for development and testing,
	// this setup is not recommended for production.
	//
	// TODO(user): If you enable certManager, uncomment the following lines:
	// - [METRICS-WITH-CERTS] at config/default/kustomization.yaml to generate and use certificates
	// managed by cert-manager for the metrics server.
	// - [PROMETHEUS-WITH-CERTS] at config/prometheus/kustomization.yaml for TLS certification.
	if len(metricsCertPath) > 0 {
		setupLog.Info("Initializing metrics certificate watcher using provided certificates",
			"metrics-cert-path", metricsCertPath, "metrics-cert-name", metricsCertName, "metrics-cert-key", metricsCertKey)

		metricsServerOptions.CertDir = metricsCertPath
		metricsServerOptions.CertName = metricsCertName
		metricsServerOptions.KeyName = metricsCertKey
	}

	mgr, err := ctrl.NewManager(ctrl.GetConfigOrDie(), ctrl.Options{
		Scheme:                 scheme,
		Metrics:                metricsServerOptions,
		WebhookServer:          webhookServer,
		HealthProbeBindAddress: probeAddr,
		LeaderElection:         enableLeaderElection,
		LeaderElectionID:       "987b98ca.openshift.io",
		// Only cache DataUploads and DataDownloads from the OADP namespace.
		// Velero creates them only there; copies in other namespaces are
		// user-created and must never reach the reconcilers. Other types
		// (VMs, PVCs, VMBs, Pods) stay cluster-wide because the controller
		// works with them in VM namespaces.
		Cache: cache.Options{
			ByObject: map[client.Object]cache.ByObject{
				&velerov2alpha1api.DataUpload{}: {
					Namespaces: map[string]cache.Config{oadpNamespace: {}},
				},
				&velerov2alpha1api.DataDownload{}: {
					Namespaces: map[string]cache.Config{oadpNamespace: {}},
				},
			},
		},
		// LeaderElectionReleaseOnCancel defines if the leader should step down voluntarily
		// when the Manager ends. This requires the binary to immediately end when the
		// Manager is stopped, otherwise, this setting is unsafe. Setting this significantly
		// speeds up voluntary leader transitions as the new leader don't have to wait
		// LeaseDuration time first.
		//
		// In the default scaffold provided, the program ends immediately after
		// the manager stops, so would be fine to enable this option. However,
		// if you are doing or is intended to do any operation such as perform cleanups
		// after the manager stops then its usage might be unsafe.
		// LeaderElectionReleaseOnCancel: true,
	})
	if err != nil {
		setupLog.Error(err, "unable to start manager")
		os.Exit(1)
	}

	kubeClient, err := kubernetes.NewForConfig(mgr.GetConfig())
	if err != nil {
		setupLog.Error(err, "unable to create kubernetes clientset")
		os.Exit(1)
	}

	// Setup KubeVirt DataUpload controller
	if err = (&controller.KubeVirtDataUploadReconciler{
		Client:                   mgr.GetClient(),
		APIReader:                mgr.GetAPIReader(),
		Scheme:                   mgr.GetScheme(),
		Log:                      ctrl.Log.WithName("controllers").WithName("KubeVirtDataUpload"),
		MaxConcurrentReconciles:  maxConcurrentReconciles,
		MaxConcurrentDataMovers:  maxConcurrentDataMovers,
		DatamoverImage:           datamoverImage,
		DatamoverImagePullPolicy: corev1.PullPolicy(datamoverImagePullPolicy),
		MaxIncrementalBackups:    maxIncrementalBackups,
		OADPNamespace:            oadpNamespace,
		StaleDataUploadThreshold: staleDataUploadThreshold,
		PodLogCollector:          controller.NewPodLogCollector(kubeClient, 100),
	}).SetupWithManager(mgr); err != nil {
		setupLog.Error(err, "unable to create controller", "controller", "KubeVirtDataUpload")
		os.Exit(1)
	}

	// Setup KubeVirt DataDownload controller
	// GetEventRecorderFor is deprecated in favor of GetEventRecorder, which returns
	// the newer events.EventRecorder interface -- this reconciler is built on
	// record.EventRecorder, so migrating is a real interface change, not a
	// rename. Deferred to its own PR.
	if err = (&controller.KubeVirtDataDownloadReconciler{
		Client:                   mgr.GetClient(),
		APIReader:                mgr.GetAPIReader(),
		EventRecorder:            mgr.GetEventRecorderFor("kubevirt-datadownload-controller"), //nolint:staticcheck
		Scheme:                   mgr.GetScheme(),
		Log:                      ctrl.Log.WithName("controllers").WithName("KubeVirtDataDownload"),
		MaxConcurrentReconciles:  maxConcurrentReconciles,
		MaxConcurrentDataMovers:  maxConcurrentDataMovers,
		DatamoverImage:           datamoverImage,
		DatamoverImagePullPolicy: corev1.PullPolicy(datamoverImagePullPolicy),
		OADPNamespace:            oadpNamespace,
		PodLogCollector:          controller.NewPodLogCollector(kubeClient, 100),
	}).SetupWithManager(mgr); err != nil {
		setupLog.Error(err, "unable to create controller", "controller", "KubeVirtDataDownload")
		os.Exit(1)
	}

	// +kubebuilder:scaffold:builder

	if err := mgr.AddHealthzCheck("healthz", healthz.Ping); err != nil {
		setupLog.Error(err, "unable to set up health check")
		os.Exit(1)
	}
	if err := mgr.AddReadyzCheck("readyz", healthz.Ping); err != nil {
		setupLog.Error(err, "unable to set up ready check")
		os.Exit(1)
	}

	setupLog.Info("starting manager")
	if err := mgr.Start(ctrl.SetupSignalHandler()); err != nil {
		setupLog.Error(err, "problem running manager")
		os.Exit(1)
	}
}
