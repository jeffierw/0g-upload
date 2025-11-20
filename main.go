package main

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"

	zgcommon "github.com/0gfoundation/0g-storage-client/common"
	"github.com/0gfoundation/0g-storage-client/common/blockchain"
	"github.com/0gfoundation/0g-storage-client/core"
	"github.com/0gfoundation/0g-storage-client/indexer"
	"github.com/0gfoundation/0g-storage-client/transfer"
	"github.com/joho/godotenv"
	"github.com/mcuadros/go-defaults"
	providers "github.com/openweb3/go-rpc-provider/provider_wrapper"
	"github.com/sirupsen/logrus"
)

const (
	defaultFragmentSizeMB = 400
	defaultReplica        = 1
)

type appConfig struct {
	RPCRoot         string
	PrivateKey      string
	IndexerRPC      string
	UploadFile      string
	DownloadFile    string
	FragmentSizeMB  int64
	ExpectedReplica uint
	WithProof       bool
}

func (c appConfig) fragmentSizeBytes() int64 {
	sizeMB := c.FragmentSizeMB
	if sizeMB <= 0 {
		sizeMB = defaultFragmentSizeMB
	}
	return sizeMB * 1024 * 1024
}

func main() {
	if err := godotenv.Load(); err != nil {
		logrus.WithError(err).Fatal("failed to load .env file")
	}

	cfg, err := loadConfig()
	if err != nil {
		logrus.Fatal(err)
	}

	setupLogger()
	ctx := context.Background()

	var providerOption providers.Option
	defaults.SetDefaults(&providerOption)

	w3client := blockchain.MustNewWeb3(cfg.RPCRoot, cfg.PrivateKey, providerOption)
	defer w3client.Close()

	idxClient, err := indexer.NewClient(cfg.IndexerRPC, indexer.IndexerClientOption{
		ProviderOption: providerOption,
		LogOption:      zgcommon.LogOption{Logger: logrus.StandardLogger()},
	})
	if err != nil {
		logrus.WithError(err).Fatal("failed to initialize indexer client")
	}
	defer idxClient.Close()

	file, err := core.Open(cfg.UploadFile)
	if err != nil {
		logrus.WithError(err).WithField("file", cfg.UploadFile).Fatal("failed to open upload file")
	}
	defer file.Close()

	uploadOpt := transfer.UploadOption{
		FinalityRequired: transfer.TransactionPacked,
		ExpectedReplica:  cfg.ExpectedReplica,
		TaskSize:         10,
		Method:           "min",
		FullTrusted:      true,
		SkipTx:           false,
	}

	uploader, err := idxClient.NewUploaderFromIndexerNodes(
		ctx,
		file.NumSegments(),
		w3client,
		uploadOpt.ExpectedReplica,
		nil,
		uploadOpt.Method,
		uploadOpt.FullTrusted,
	)
	if err != nil {
		logrus.WithError(err).Fatal("failed to initialize uploader")
	}
	uploader.WithRoutines(runtime.GOMAXPROCS(0))

	logrus.Infof("开始上传文件 %s，分片大小 %d MB", cfg.UploadFile, cfg.fragmentSizeBytes()/(1024*1024))
	_, roots, err := uploader.SplitableUpload(ctx, file, cfg.fragmentSizeBytes(), uploadOpt)
	if err != nil {
		logrus.WithError(err).Fatal("SplitableUpload failed")
	}

	rootStrings := make([]string, len(roots))
	for i, root := range roots {
		rootStrings[i] = root.Hex()
	}
	logrus.Infof("上传完成，生成 %d 个 root: %v", len(rootStrings), rootStrings)

	if len(rootStrings) == 0 {
		logrus.Warn("未返回任何 root，跳过下载步骤")
		return
	}

	if err := ensureDir(cfg.DownloadFile); err != nil {
		logrus.WithError(err).Fatal("failed to prepare download directory")
	}

	logrus.Infof("开始下载分片至 %s（校验证明: %t）", cfg.DownloadFile, cfg.WithProof)
	if err := idxClient.DownloadFragments(ctx, rootStrings, cfg.DownloadFile, cfg.WithProof); err != nil {
		logrus.WithError(err).Fatal("DownloadFragments failed")
	}

	logrus.Infof("文件下载并合并完成：%s", cfg.DownloadFile)
}

func loadConfig() (*appConfig, error) {
	cfg := &appConfig{
		RPCRoot:      strings.TrimSpace(os.Getenv("OG_RPC_URL")),
		PrivateKey:   strings.TrimSpace(os.Getenv("OG_PRIVATE_KEY")),
		IndexerRPC:   strings.TrimSpace(os.Getenv("OG_INDEXER_RPC")),
		UploadFile:   valueOrDefault("OG_UPLOAD_FILE", "./4GB.bin"),
		DownloadFile: valueOrDefault("OG_DOWNLOAD_FILE", "./downloaded/merged.bin"),
	}

	if cfg.RPCRoot == "" {
		return nil, fmt.Errorf("OG_RPC_URL is required")
	}
	if cfg.PrivateKey == "" {
		return nil, fmt.Errorf("OG_PRIVATE_KEY is required")
	}
	if cfg.IndexerRPC == "" {
		return nil, fmt.Errorf("OG_INDEXER_RPC is required")
	}

	if fragmentEnv := strings.TrimSpace(os.Getenv("OG_FRAGMENT_SIZE_MB")); fragmentEnv != "" {
		size, err := strconv.ParseInt(fragmentEnv, 10, 64)
		if err != nil {
			return nil, fmt.Errorf("invalid OG_FRAGMENT_SIZE_MB: %w", err)
		}
		cfg.FragmentSizeMB = size
	} else {
		cfg.FragmentSizeMB = defaultFragmentSizeMB
	}

	if replicaEnv := strings.TrimSpace(os.Getenv("OG_EXPECTED_REPLICA")); replicaEnv != "" {
		value, err := strconv.ParseUint(replicaEnv, 10, 32)
		if err != nil {
			return nil, fmt.Errorf("invalid OG_EXPECTED_REPLICA: %w", err)
		}
		cfg.ExpectedReplica = uint(value)
	} else {
		cfg.ExpectedReplica = defaultReplica
	}

	if proofEnv := strings.TrimSpace(os.Getenv("OG_WITH_PROOF")); proofEnv != "" {
		value, err := strconv.ParseBool(proofEnv)
		if err != nil {
			return nil, fmt.Errorf("invalid OG_WITH_PROOF: %w", err)
		}
		cfg.WithProof = value
	}

	return cfg, nil
}

func valueOrDefault(key, fallback string) string {
	v := strings.TrimSpace(os.Getenv(key))
	if v == "" {
		return fallback
	}
	return v
}

func ensureDir(path string) error {
	dir := filepath.Dir(path)
	if dir == "" || dir == "." {
		return nil
	}
	return os.MkdirAll(dir, 0o755)
}

func setupLogger() {
	logrus.SetFormatter(&logrus.TextFormatter{
		FullTimestamp: true,
	})
	logrus.SetLevel(logrus.InfoLevel)
}
