package store

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"auth-server/internal/rbac"

	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
	"golang.org/x/crypto/bcrypt"
)

var (
	ErrNoLocalUser  = errors.New("no local user for this identity")
	ErrUserDisabled = errors.New("user disabled")
)

type User struct {
	ID           string `bson:"_id"`
	Username     string `bson:"username"`
	PasswordHash string `bson:"password_hash"`
	Enabled      bool   `bson:"enabled"`
	OIDCSub      string `bson:"oidc_sub,omitempty"`
}

// AuditEvent is one append-only record. Passwords, private keys, and raw tokens are never stored.
type AuditEvent struct {
	Time     time.Time `bson:"time" json:"time"`
	Actor    string    `bson:"actor" json:"actor"`
	Action   string    `bson:"action" json:"action"`
	Resource string    `bson:"resource" json:"resource"`
	Success  bool      `bson:"success" json:"success"`
	Source   string    `bson:"source" json:"source"`
}

type Binding struct {
	UserID   string `bson:"user_id"`
	Role     string `bson:"role"`
	Resource string `bson:"resource"`
}

type Role struct {
	ID          string   `bson:"_id"`
	Name        string   `bson:"name"`
	Permissions []string `bson:"permissions"`
}

type revocation struct {
	JTI       string    `bson:"_id"`
	Subject   string    `bson:"subject"`
	ExpiresAt time.Time `bson:"expires_at"`
}

type Store struct {
	users       *mongo.Collection
	bindings    *mongo.Collection
	roles       *mongo.Collection
	revocations *mongo.Collection
	audit       *mongo.Collection
}

func Connect(ctx context.Context, uri string) (*Store, error) {
	client, err := mongo.Connect(ctx, options.Client().ApplyURI(uri))
	if err != nil {
		return nil, err
	}
	if err := client.Ping(ctx, nil); err != nil {
		return nil, err
	}
	db := client.Database("gfs_auth")
	s := &Store{
		users:       db.Collection("users"),
		bindings:    db.Collection("bindings"),
		roles:       db.Collection("roles"),
		revocations: db.Collection("revocations"),
		audit:       db.Collection("audit"),
	}
	_, _ = s.users.Indexes().CreateOne(ctx, mongo.IndexModel{
		Keys:    bson.D{{Key: "username", Value: 1}},
		Options: options.Index().SetUnique(true),
	})
	_, _ = s.users.Indexes().CreateOne(ctx, mongo.IndexModel{
		Keys:    bson.D{{Key: "oidc_sub", Value: 1}},
		Options: options.Index().SetUnique(true).SetSparse(true),
	})
	_, _ = s.audit.Indexes().CreateOne(ctx, mongo.IndexModel{
		Keys: bson.D{{Key: "time", Value: -1}},
	})
	_, _ = s.audit.Indexes().CreateOne(ctx, mongo.IndexModel{
		Keys: bson.D{{Key: "actor", Value: 1}},
	})
	// Drop revoked jti documents at expires_at. Queries still filter on
	// expiry because the TTL monitor does not run continuously.
	_, _ = s.revocations.Indexes().CreateOne(ctx, mongo.IndexModel{
		Keys:    bson.D{{Key: "expires_at", Value: 1}},
		Options: options.Index().SetExpireAfterSeconds(0),
	})
	return s, nil
}

func (s *Store) EnsureBuiltInRoles(ctx context.Context) error {
	for _, name := range []string{rbac.RoleAdmin, rbac.RoleEditor, rbac.RoleViewer} {
		perms, _ := rbac.BuiltInRolePermissions(name)
		_, err := s.roles.UpdateOne(ctx,
			bson.M{"_id": name},
			bson.M{"$setOnInsert": Role{ID: name, Name: name, Permissions: perms}},
			options.Update().SetUpsert(true),
		)
		if err != nil {
			return err
		}
	}
	return nil
}

func (s *Store) EnsureAdmin(ctx context.Context, username, password string) error {
	if username == "" || password == "" {
		return fmt.Errorf("bootstrap admin username and password are required")
	}
	n, err := s.users.CountDocuments(ctx, bson.M{"_id": username})
	if err != nil {
		return err
	}
	if n > 0 {
		return nil
	}
	if err := s.CreateUser(ctx, username, password); err != nil {
		return err
	}
	return s.CreateBinding(ctx, username, rbac.RoleAdmin, "*")
}

func (s *Store) CreateUser(ctx context.Context, username, password string) error {
	return s.CreateUserWithOIDC(ctx, username, password, "")
}

// CreateUserWithOIDC stores oidcSub on the user when the account is created with an external subject.
func (s *Store) CreateUserWithOIDC(ctx context.Context, username, password, oidcSub string) error {
	if username == "" || password == "" {
		return fmt.Errorf("username and password are required")
	}
	oidcSub = strings.TrimSpace(oidcSub)
	hash, err := bcrypt.GenerateFromPassword([]byte(password), bcrypt.DefaultCost)
	if err != nil {
		return err
	}
	_, err = s.users.InsertOne(ctx, User{
		ID:           username,
		Username:     username,
		PasswordHash: string(hash),
		Enabled:      true,
		OIDCSub:      oidcSub,
	})
	if mongo.IsDuplicateKeyError(err) {
		if oidcSub != "" && strings.Contains(err.Error(), "oidc_sub") {
			return fmt.Errorf("oidc_sub is already linked to a user")
		}
		return fmt.Errorf("user %q already exists", username)
	}
	return err
}

func (s *Store) Authenticate(ctx context.Context, username, password string) (*User, error) {
	var user User
	err := s.users.FindOne(ctx, bson.M{"_id": username}).Decode(&user)
	if err == mongo.ErrNoDocuments {
		return nil, fmt.Errorf("invalid username or password")
	}
	if err != nil {
		return nil, err
	}
	if !user.Enabled {
		return nil, fmt.Errorf("user disabled")
	}
	if bcrypt.CompareHashAndPassword([]byte(user.PasswordHash), []byte(password)) != nil {
		return nil, fmt.Errorf("invalid username or password")
	}
	return &user, nil
}

func (s *Store) CreateBinding(ctx context.Context, username, role, resource string) error {
	if _, ok, err := s.rolePermissions(ctx, role); err != nil {
		return err
	} else if !ok {
		return fmt.Errorf("unknown role %q", role)
	}
	if resource == "" {
		resource = "*"
	}
	n, err := s.users.CountDocuments(ctx, bson.M{"_id": username})
	if err != nil {
		return err
	}
	if n == 0 {
		return fmt.Errorf("user %q not found", username)
	}
	_, err = s.bindings.InsertOne(ctx, Binding{UserID: username, Role: role, Resource: resource})
	return err
}

func (s *Store) Grants(ctx context.Context, userID string) ([]rbac.Grant, error) {
	cur, err := s.bindings.Find(ctx, bson.M{"user_id": userID})
	if err != nil {
		return nil, err
	}
	defer cur.Close(ctx)
	var grants []rbac.Grant
	for cur.Next(ctx) {
		var b Binding
		if err := cur.Decode(&b); err != nil {
			return nil, err
		}
		perms, ok, err := s.rolePermissions(ctx, b.Role)
		if err != nil {
			return nil, err
		}
		if !ok {
			// A binding whose custom role is not stored grants nothing.
			continue
		}
		for _, p := range perms {
			grants = append(grants, rbac.Grant{Permission: p, Resource: b.Resource})
		}
	}
	return grants, cur.Err()
}

func (s *Store) rolePermissions(ctx context.Context, role string) ([]string, bool, error) {
	var doc Role
	err := s.roles.FindOne(ctx, bson.M{"_id": role}).Decode(&doc)
	if err == mongo.ErrNoDocuments {
		perms, ok := rbac.ResolvePermissions(role, nil, false)
		return perms, ok, nil
	}
	if err != nil {
		return nil, false, err
	}
	perms, ok := rbac.ResolvePermissions(role, doc.Permissions, true)
	return perms, ok, nil
}

func (s *Store) CreateRole(ctx context.Context, name string, perms []string) error {
	name = strings.TrimSpace(name)
	if err := rbac.ValidRoleName(name); err != nil {
		return err
	}
	if err := rbac.BuiltInMutationError(name); err != nil {
		return err
	}
	normalized, err := rbac.NormalizePermissions(perms)
	if err != nil {
		return err
	}
	_, err = s.roles.InsertOne(ctx, Role{ID: name, Name: name, Permissions: normalized})
	if mongo.IsDuplicateKeyError(err) {
		return fmt.Errorf("role %q already exists", name)
	}
	return err
}

func (s *Store) UpdateRole(ctx context.Context, name string, perms []string) error {
	name = strings.TrimSpace(name)
	if err := rbac.ValidRoleName(name); err != nil {
		return err
	}
	if err := rbac.BuiltInMutationError(name); err != nil {
		return err
	}
	normalized, err := rbac.NormalizePermissions(perms)
	if err != nil {
		return err
	}
	res, err := s.roles.UpdateOne(ctx,
		bson.M{"_id": name},
		bson.M{"$set": bson.M{"name": name, "permissions": normalized}},
	)
	if err != nil {
		return err
	}
	if res.MatchedCount == 0 {
		return fmt.Errorf("role %q not found", name)
	}
	return nil
}

// UserForOIDC maps an external subject to a local user that already exists.
// It does not create users. A missing subject fails closed.
func (s *Store) UserForOIDC(ctx context.Context, sub string) (*User, error) {
	sub = strings.TrimSpace(sub)
	if sub == "" {
		return nil, ErrNoLocalUser
	}
	var user User
	err := s.users.FindOne(ctx, bson.M{"oidc_sub": sub}).Decode(&user)
	if err == nil {
		return enabledUser(&user)
	}
	if err != mongo.ErrNoDocuments {
		return nil, err
	}
	err = s.users.FindOne(ctx, bson.M{"_id": sub}).Decode(&user)
	if err == nil {
		return enabledUser(&user)
	}
	if err != mongo.ErrNoDocuments {
		return nil, err
	}
	n, err := s.bindings.CountDocuments(ctx, bson.M{"user_id": sub})
	if err != nil {
		return nil, err
	}
	if n == 0 {
		return nil, ErrNoLocalUser
	}
	return &User{ID: sub, Username: sub, Enabled: true}, nil
}

func enabledUser(user *User) (*User, error) {
	if user == nil || !user.Enabled {
		return nil, ErrUserDisabled
	}
	return user, nil
}

func (s *Store) AppendAudit(ctx context.Context, ev AuditEvent) error {
	if ev.Action == "" {
		return fmt.Errorf("audit action is required")
	}
	if ev.Source != "auth" && ev.Source != "gateway" {
		return fmt.Errorf("invalid audit source")
	}
	if ev.Time.IsZero() {
		ev.Time = time.Now().UTC()
	} else {
		ev.Time = ev.Time.UTC()
	}
	_, err := s.audit.InsertOne(ctx, ev)
	return err
}

func (s *Store) ListAudit(ctx context.Context, actor string, limit int64) ([]AuditEvent, error) {
	if limit <= 0 {
		limit = 50
	}
	if limit > 200 {
		limit = 200
	}
	filter := bson.M{}
	if actor != "" {
		filter["actor"] = actor
	}
	cur, err := s.audit.Find(ctx, filter, options.Find().
		SetSort(bson.D{{Key: "time", Value: -1}}).
		SetLimit(limit))
	if err != nil {
		return nil, err
	}
	defer cur.Close(ctx)
	out := []AuditEvent{}
	for cur.Next(ctx) {
		var ev AuditEvent
		if err := cur.Decode(&ev); err != nil {
			return nil, err
		}
		out = append(out, ev)
	}
	return out, cur.Err()
}

// Revoke records an access-token jti until expiresAt. The same jti can be
// revoked again; the expiry is replaced.
func (s *Store) Revoke(ctx context.Context, jti, subject string, expiresAt time.Time) error {
	if jti == "" {
		return fmt.Errorf("jti is required")
	}
	if expiresAt.IsZero() {
		return fmt.Errorf("revocation expiry is required")
	}
	_, err := s.revocations.UpdateOne(ctx,
		bson.M{"_id": jti},
		bson.M{"$set": bson.M{
			"subject":    subject,
			"expires_at": expiresAt.UTC(),
		}},
		options.Update().SetUpsert(true),
	)
	return err
}

// IsRevoked reports whether jti is an unexpired revoked access token.
func (s *Store) IsRevoked(ctx context.Context, jti string) (bool, error) {
	if jti == "" {
		return false, nil
	}
	err := s.revocations.FindOne(ctx, bson.M{
		"_id":        jti,
		"expires_at": bson.M{"$gt": time.Now().UTC()},
	}).Err()
	if err == mongo.ErrNoDocuments {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return true, nil
}

// ListUnexpired returns revoked access-token jti values that have not expired.
func (s *Store) ListUnexpired(ctx context.Context) ([]string, error) {
	cur, err := s.revocations.Find(ctx, bson.M{
		"expires_at": bson.M{"$gt": time.Now().UTC()},
	})
	if err != nil {
		return nil, err
	}
	defer cur.Close(ctx)
	out := []string{}
	for cur.Next(ctx) {
		var doc revocation
		if err := cur.Decode(&doc); err != nil {
			return nil, err
		}
		if doc.JTI != "" {
			out = append(out, doc.JTI)
		}
	}
	return out, cur.Err()
}

func Timeout() (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.Background(), 5*time.Second)
}
