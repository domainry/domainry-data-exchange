// Package dataexchangesdkadapter adapts application use cases to the public SDK.
package dataexchangesdkadapter

import (
	"context"

	dataexchange "github.com/domainry/domainry-data-exchange-sdk"
	"github.com/domainry/domainry-data-exchange-sdk/modulehost"
	dataexchangeapplication "github.com/domainry/domainry-data-exchange/internal/application/dataexchange"
	dataexchangerepository "github.com/domainry/domainry-data-exchange/internal/domain/dataexchange/repository"
	dataexchangemonitoring "github.com/domainry/domainry-data-exchange/internal/monitoring"
	"github.com/domainry/domainry-foundation/modulehttp"
	monitoringmodulehost "github.com/domainry/domainry-monitoring-sdk/modulehost"
)

// Binding deliberately embeds the application service: the adapter owns the
// SDK-facing type while orchestration remains in the application layer.
type Binding struct {
	*dataexchangeapplication.Service
	adapters           []modulehttp.Adapter
	monitoringProvider monitoringmodulehost.Provider
	monitoringRuntime  *dataexchangemonitoring.RuntimeState
}

func NewBinding(application dataexchange.ApplicationRef, host modulehost.Host, store dataexchangerepository.JobRepository, provider monitoringmodulehost.Provider, runtime *dataexchangemonitoring.RuntimeState) *Binding {
	return &Binding{Service: dataexchangeapplication.NewService(application, host, store), monitoringProvider: provider, monitoringRuntime: runtime}
}

func (b *Binding) MonitoringProvider() monitoringmodulehost.Provider {
	if b == nil {
		return nil
	}
	return b.monitoringProvider
}

func (b *Binding) Start(ctx context.Context, config dataexchange.WorkerConfig) <-chan struct{} {
	if b == nil || b.Service == nil {
		done := make(chan struct{})
		close(done)
		return done
	}
	if !config.Enabled {
		return b.Service.Start(ctx, config)
	}
	done := b.Service.Start(ctx, config)
	if b.monitoringRuntime == nil {
		return done
	}
	b.monitoringRuntime.SetWorkerRunning(true)
	observed := make(chan struct{})
	go func() {
		defer close(observed)
		<-done
		b.monitoringRuntime.SetWorkerRunning(false)
	}()
	return observed
}

func (b *Binding) SetHTTPAdapters(adapters []modulehttp.Adapter) {
	b.adapters = append([]modulehttp.Adapter(nil), adapters...)
}

func (b *Binding) HTTPAdapters() []modulehttp.Adapter {
	return append([]modulehttp.Adapter(nil), b.adapters...)
}

var _ dataexchange.Binding = (*Binding)(nil)
var _ interface {
	MonitoringProvider() monitoringmodulehost.Provider
} = (*Binding)(nil)
var _ dataexchange.SubjectLifecyclePersistenceBinding = (*Binding)(nil)
var _ modulehttp.Provider = (*Binding)(nil)
