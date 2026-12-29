package contract

import "context"

type (
	softDeleteCtxKey   struct{}
	inPreloadCtxKey    struct{}
	tenantCtxKey       struct{}
	bypassTenantCtxKey struct{}
)

// WithSoftDeleteMode attaches an explicit SoftDeleteMode to ctx.
func WithSoftDeleteMode(ctx context.Context, mode SoftDeleteMode) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, softDeleteCtxKey{}, mode)
}

// WithIncludeDeleted returns a context that includes soft-deleted rows in queries.
func WithIncludeDeleted(ctx context.Context) context.Context {
	return WithSoftDeleteMode(ctx, SoftDeleteIncludeDeleted)
}

// WithOnlyDeleted returns a context that queries only soft-deleted rows.
func WithOnlyDeleted(ctx context.Context) context.Context {
	return WithSoftDeleteMode(ctx, SoftDeleteOnlyDeleted)
}

// WithActiveOnly returns a context that explicitly queries only active rows.
func WithActiveOnly(ctx context.Context) context.Context {
	return WithSoftDeleteMode(ctx, SoftDeleteActiveOnly)
}

// SoftDeleteModeFromContext extracts an explicit SoftDeleteMode from ctx.
func SoftDeleteModeFromContext(ctx context.Context) (SoftDeleteMode, bool) {
	if ctx == nil {
		return SoftDeleteActiveOnly, false
	}
	mode, ok := ctx.Value(softDeleteCtxKey{}).(SoftDeleteMode)
	return mode, ok
}

// WithInPreload marks ctx as executing inside a GORM Preload query.
func WithInPreload(ctx context.Context) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, inPreloadCtxKey{}, true)
}

// IsInPreload reports whether ctx is marked as executing inside a GORM Preload.
func IsInPreload(ctx context.Context) bool {
	if ctx == nil {
		return false
	}
	v, _ := ctx.Value(inPreloadCtxKey{}).(bool)
	return v
}

// WithTenant attaches a tenant identifier to ctx for multi-tenancy scoping.
func WithTenant(ctx context.Context, tenantID any) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, tenantCtxKey{}, tenantID)
}

// TenantFromContext returns the tenant identifier stored in ctx, if any.
func TenantFromContext(ctx context.Context) (any, bool) {
	if ctx == nil {
		return nil, false
	}
	val := ctx.Value(tenantCtxKey{})
	if val == nil {
		return nil, false
	}
	return val, true
}

// BypassTenantScope marks ctx to skip automatic multi-tenancy filtering.
func BypassTenantScope(ctx context.Context) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, bypassTenantCtxKey{}, true)
}

// IsTenantScopeBypassed reports whether multi-tenancy filtering is bypassed on ctx.
func IsTenantScopeBypassed(ctx context.Context) bool {
	if ctx == nil {
		return false
	}
	v, _ := ctx.Value(bypassTenantCtxKey{}).(bool)
	return v
}
