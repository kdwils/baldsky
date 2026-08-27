package cmd

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"github.com/google/uuid"
	"github.com/spf13/cobra"
	"github.com/spf13/viper"
	"golang.org/x/crypto/bcrypt"

	"github.com/kdwils/baldsky/config"
	"github.com/kdwils/baldsky/db"
	"github.com/kdwils/baldsky/db/gen"
)

var migrateCmd = &cobra.Command{
	Use:   "migrate",
	Short: "Run one-time data migrations",
}

var (
	legacyAdminEmail    string
	legacyAdminPassword string
)

var legacyConfigCmd = &cobra.Command{
	Use:   "legacy-config",
	Short: "Seed the database with pipelines from the legacy YAML config",
	RunE:  runLegacyConfigMigration,
}

func init() {
	rootCmd.AddCommand(migrateCmd)
	migrateCmd.AddCommand(legacyConfigCmd)
	legacyConfigCmd.Flags().StringVar(&legacyAdminEmail, "admin-email", "admin@baldsky.local", "email for the admin user that will own migrated pipelines")
	legacyConfigCmd.Flags().StringVar(&legacyAdminPassword, "admin-password", "", "password for the admin user (defaults to server.admin_token, or a generated password if unset)")
}

func runLegacyConfigMigration(cmd *cobra.Command, args []string) error {
	cfg, err := config.New(viper.GetViper())
	if err != nil {
		return err
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	postgres, err := db.New(ctx, cfg.Database.DSN, cfg.Database.ReconnectDelay)
	if err != nil {
		return err
	}
	defer postgres.Close()

	if err := postgres.Migrate(); err != nil {
		return fmt.Errorf("running migrations: %w", err)
	}

	q := gen.New(postgres.DB)

	admin, err := ensureAdminUser(ctx, q, legacyAdminEmail, legacyAdminPassword, cfg.Server.AdminToken)
	if err != nil {
		return fmt.Errorf("ensuring admin user: %w", err)
	}

	for _, p := range cfg.Pipelines {
		if err := migrateLegacyPipeline(ctx, q, admin.ID, p); err != nil {
			return fmt.Errorf("pipeline %s: %w", p.ShortName, err)
		}
	}

	return nil
}

func ensureAdminUser(ctx context.Context, q *gen.Queries, email, password, fallbackPassword string) (gen.User, error) {
	existing, err := q.GetUserByEmail(ctx, email)
	if err == nil {
		fmt.Printf("using existing admin user %s (%s)\n", existing.Email, existing.ID)
		return existing, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return gen.User{}, fmt.Errorf("looking up admin user: %w", err)
	}

	if password == "" {
		password = fallbackPassword
	}
	if password == "" {
		password, err = randomPassword()
		if err != nil {
			return gen.User{}, fmt.Errorf("generating admin password: %w", err)
		}
		fmt.Printf("generated admin password: %s\n", password)
	}

	hash, err := bcrypt.GenerateFromPassword([]byte(password), bcrypt.DefaultCost)
	if err != nil {
		return gen.User{}, fmt.Errorf("hashing admin password: %w", err)
	}

	admin, err := q.CreateUser(ctx, gen.CreateUserParams{
		Email:        email,
		PasswordHash: string(hash),
		DisplayName:  "Admin",
		Role:         "admin",
	})
	if err != nil {
		return gen.User{}, fmt.Errorf("creating admin user: %w", err)
	}

	fmt.Printf("created admin user %s (%s)\n", admin.Email, admin.ID)
	return admin, nil
}

func randomPassword() (string, error) {
	buf := make([]byte, 16)
	if _, err := rand.Read(buf); err != nil {
		return "", err
	}
	return hex.EncodeToString(buf), nil
}

func migrateLegacyPipeline(ctx context.Context, q *gen.Queries, adminID uuid.UUID, p config.PipelineConfig) error {
	existing, err := q.GetPipelineByUserAndShortName(ctx, gen.GetPipelineByUserAndShortNameParams{
		UserID:    adminID,
		ShortName: p.ShortName,
	})

	var pipelineID uuid.UUID
	switch {
	case err == nil:
		pipelineID = existing.ID
		fmt.Printf("[%s] pipeline already exists, updating\n", p.ShortName)
		if _, err := q.UpdatePipeline(ctx, gen.UpdatePipelineParams{
			DisplayName:    p.DisplayName,
			Description:    p.Description,
			CollectionName: p.CollectionName,
			LinkLabel:      p.LinkLabel,
			LinkUrl:        p.LinkURL,
			RequireMedia:   p.RequireMedia,
			Enabled:        p.Enabled,
			ID:             pipelineID,
		}); err != nil {
			return fmt.Errorf("updating pipeline: %w", err)
		}
	case errors.Is(err, sql.ErrNoRows):
		created, err := q.CreatePipeline(ctx, gen.CreatePipelineParams{
			UserID:         adminID,
			ShortName:      p.ShortName,
			DisplayName:    p.DisplayName,
			Description:    p.Description,
			CollectionName: p.CollectionName,
			LinkLabel:      p.LinkLabel,
			LinkUrl:        p.LinkURL,
			RequireMedia:   p.RequireMedia,
			Enabled:        p.Enabled,
		})
		if err != nil {
			return fmt.Errorf("creating pipeline: %w", err)
		}
		pipelineID = created.ID
		fmt.Printf("[%s] created pipeline %s\n", p.ShortName, pipelineID)
	default:
		return fmt.Errorf("looking up pipeline: %w", err)
	}

	if err := q.DeletePipelineKeywords(ctx, pipelineID); err != nil {
		return fmt.Errorf("clearing keywords: %w", err)
	}
	if err := replaceKeywords(ctx, q, pipelineID, gen.KeywordTypePrimary, p.Keywords); err != nil {
		return err
	}
	if err := replaceKeywords(ctx, q, pipelineID, gen.KeywordTypeExclude, p.ExcludeKeywords); err != nil {
		return err
	}
	if err := replaceKeywords(ctx, q, pipelineID, gen.KeywordTypeContextKeyword, p.ContextKeywords); err != nil {
		return err
	}
	if err := replaceKeywords(ctx, q, pipelineID, gen.KeywordTypeContextWord, p.ContextWords); err != nil {
		return err
	}

	if err := q.DeletePipelineLanguages(ctx, pipelineID); err != nil {
		return fmt.Errorf("clearing languages: %w", err)
	}
	if len(p.Languages) > 0 {
		if err := q.InsertPipelineLanguages(ctx, gen.InsertPipelineLanguagesParams{
			PipelineID: pipelineID,
			Languages:  p.Languages,
		}); err != nil {
			return fmt.Errorf("inserting languages: %w", err)
		}
	}

	if err := q.DeletePipelineBlockedDIDs(ctx, pipelineID); err != nil {
		return fmt.Errorf("clearing blocked dids: %w", err)
	}
	if len(p.BlockDIDs) > 0 {
		if err := q.InsertPipelineBlockedDIDs(ctx, gen.InsertPipelineBlockedDIDsParams{
			PipelineID: pipelineID,
			Dids:       p.BlockDIDs,
		}); err != nil {
			return fmt.Errorf("inserting blocked dids: %w", err)
		}
	}

	if p.Enabled {
		if err := q.SetPipelinePublished(ctx, gen.SetPipelinePublishedParams{
			Published: true,
			ID:        pipelineID,
		}); err != nil {
			return fmt.Errorf("marking pipeline published: %w", err)
		}
	}

	affected, err := q.BackfillPostPipelineID(ctx, gen.BackfillPostPipelineIDParams{
		PipelineID: uuid.NullUUID{UUID: pipelineID, Valid: true},
		FeedName:   p.ShortName,
	})
	if err != nil {
		return fmt.Errorf("backfilling posts: %w", err)
	}
	fmt.Printf("[%s] backfilled %d posts\n", p.ShortName, affected)

	return nil
}

func replaceKeywords(ctx context.Context, q *gen.Queries, pipelineID uuid.UUID, keywordType gen.KeywordType, keywords []string) error {
	if len(keywords) == 0 {
		return nil
	}
	if err := q.InsertPipelineKeywords(ctx, gen.InsertPipelineKeywordsParams{
		PipelineID: pipelineID,
		Type:       keywordType,
		Keywords:   keywords,
	}); err != nil {
		return fmt.Errorf("inserting %s keywords: %w", keywordType, err)
	}
	return nil
}
