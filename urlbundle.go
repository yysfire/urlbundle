package main

import (
	"archive/zip"
	"bytes"
	"crypto/tls"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/net/html"
)

func main() {
	if len(os.Args) < 3 {
		fmt.Println("Usage: go run main.go <url> <output_zip_filename>")
		fmt.Println("Example: go run main.go http://example.com/dir/ output.zip")
		os.Exit(1)
	}

	targetURL := os.Args[1]
	outputZip := os.Args[2]

	// 创建临时目录
	tempDir, err := os.MkdirTemp("", "download-*")
	if err != nil {
		log.Fatalf("Error creating temp directory: %v", err)
	}
	defer os.RemoveAll(tempDir)

	log.Printf("Starting download from: %s\n", targetURL)

	// 解析基础URL
	baseURL, err := url.Parse(targetURL)
	if err != nil {
		log.Fatalf("Error parsing URL: %v", err)
	}
	if !strings.HasSuffix(baseURL.Path, "/") {
		baseURL.Path += "/"
	}

	var (
		wg             sync.WaitGroup
		taskCount      int64                    // 使用原子操作的任务计数器
		discoverQueue  = make(chan string, 100) // 目录发现队列
		downloadQueue  = make(chan string, 100) // 文件下载队列
		collectedFiles []string
		fileMutex      sync.Mutex
	)

	// 初始任务加入队列
	atomic.AddInt64(&taskCount, 1)
	discoverQueue <- targetURL

	// 启动目录发现消费者
	wg.Add(1)
	go func() {
		defer wg.Done()
		for dir := range discoverQueue {
			// 处理目录，可能会添加新任务
			processDirectory(dir, baseURL, &taskCount, discoverQueue, downloadQueue)
			atomic.AddInt64(&taskCount, -1)
		}
	}()

	// 启动文件下载消费者（多个并发）
	downloaderCount := 5 // 可以调整并发下载数量
	wg.Add(downloaderCount)
	for range downloaderCount {
		go func() {
			defer wg.Done()
			for fileURL := range downloadQueue {
				if localPath, err1 := downloadFile(fileURL, targetURL, tempDir); err1 != nil {
					log.Printf("下载失败 %s: %v", fileURL, err1)
				} else {
					fileMutex.Lock()
					collectedFiles = append(collectedFiles, localPath)
					fileMutex.Unlock()
				}
				atomic.AddInt64(&taskCount, -1)
			}
		}()
	}

	// 监控任务完成情况
	done := make(chan struct{})
	go func() {
		for {
			// 检查是否所有任务已完成
			if atomic.LoadInt64(&taskCount) == 0 {
				close(discoverQueue)
				close(downloadQueue)
				close(done)
				return
			}
			time.Sleep(100 * time.Millisecond) // 避免忙等待
		}
	}()

	// 等待所有任务完成或超时
	select {
	case <-done:
		log.Println("所有下载任务已完成")
	case <-time.After(10 * time.Minute):
		log.Println("超时：10分钟内未完成所有下载任务")
	}

	// 等待所有消费者协程退出
	wg.Wait()

	// 创建ZIP文件
	log.Printf("开始创建ZIP存档: %s\n", outputZip)
	err = createZipArchive(collectedFiles, tempDir, outputZip)
	if err != nil {
		log.Fatalf("创建ZIP文件错误: %v", err)
	}

	log.Printf("成功创建存档，包含 %d 个文件\n", len(collectedFiles))
}

// 处理目录页面
func processDirectory(dirURL string, baseURL *url.URL, taskCount *int64,
	discoverQueue chan<- string, downloadQueue chan<- string,
) {
	resp, err := http.Get(dirURL)
	if err != nil {
		log.Printf("获取目录错误 %s: %v", dirURL, err)
		return
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		log.Printf("HTTP错误 %s: %s", dirURL, resp.Status)
		return
	}

	// 解析HTML内容
	doc, err := html.Parse(resp.Body)
	if err != nil {
		log.Printf("解析HTML错误 %s: %v", dirURL, err)
		return
	}

	// 提取所有链接
	extractLinks(doc, baseURL, dirURL, func(currentURL string, isDir bool) {
		// 检查是否在同一个域名下
		parsedURL, err := url.Parse(currentURL)
		if err != nil || parsedURL.Host != baseURL.Host {
			return
		}

		// 检查是否已经处理过
		if isDir && !strings.HasPrefix(currentURL, baseURL.String()) {
			return
		}

		// 增加任务计数
		atomic.AddInt64(taskCount, 1)

		if isDir {
			// 添加到目录发现队列
			discoverQueue <- currentURL
		} else {
			// 添加到文件下载队列
			downloadQueue <- currentURL
		}
	})
}

// 从HTML提取链接
func extractLinks(n *html.Node, baseURL *url.URL, currentDir string, callback func(url string, isDir bool)) {
	if n.Type == html.ElementNode && n.Data == "a" {
		for _, attr := range n.Attr {
			if attr.Key == "href" {
				href := strings.TrimSpace(attr.Val)
				if href == "" || href == "#" || href == "./" {
					continue
				}

				// 解析完整URL
				fullURL, err := resolveURL(baseURL, currentDir, href)
				if err != nil {
					continue
				}

				// 判断是目录还是文件
				isDir := strings.HasSuffix(href, "/")
				callback(fullURL, isDir)
			}
		}
	}

	for c := n.FirstChild; c != nil; c = c.NextSibling {
		extractLinks(c, baseURL, currentDir, callback)
	}
}

// 解析URL
func resolveURL(baseURL *url.URL, currentDir, relative string) (string, error) {
	// 处理相对路径
	if strings.HasPrefix(relative, "/") {
		// 站点绝对路径
		return baseURL.ResolveReference(&url.URL{Path: relative}).String(), nil
	} else if strings.HasPrefix(relative, "./") {
		// 当前目录相对路径
		currentDirURL, _ := url.Parse(currentDir)
		return currentDirURL.ResolveReference(&url.URL{Path: relative}).String(), nil
	} else if strings.HasPrefix(relative, "../") {
		// 父目录
		currentDirURL, _ := url.Parse(currentDir)
		parentDir := path.Dir(strings.TrimSuffix(currentDirURL.Path, "/"))
		fullPath := path.Join(parentDir, relative)
		return baseURL.ResolveReference(&url.URL{Path: fullPath}).String(), nil
	} else {
		// 直接相对路径
		currentDirURL, _ := url.Parse(currentDir)
		return currentDirURL.ResolveReference(&url.URL{Path: relative}).String(), nil
	}
}

// 下载文件
func downloadFile(fileURL, baseURL, tempDir string) (string, error) {
	log.Printf("Starting download: %s\n", fileURL)
	// 发送HTTP请求
	client := &http.Client{
		Transport: &http.Transport{TLSClientConfig: &tls.Config{InsecureSkipVerify: true}},
	}
	resp, err := client.Get(fileURL)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("HTTP error: %s", resp.Status)
	}

	if strings.Contains(fileURL, "?") {
		fileURL = strings.Split(fileURL, "?")[0]
	}
	fileURL, err = url.PathUnescape(fileURL)
	if err != nil {
		return "", err
	}

	// 创建本地文件
	relPath := strings.TrimPrefix(fileURL, baseURL)
	// log.Printf("relPath=%s\n", relPath)
	localPath := filepath.Join(tempDir, relPath)
	// log.Printf("localPath=%s\n", localPath)
	parentDir := filepath.Dir(localPath)
	// log.Printf("parentDir=%s\n", parentDir)
	// 目录不存在时创建
	err = os.MkdirAll(parentDir, os.ModeDir)
	if err != nil {
		return "", err
	}

	file, err := os.Create(localPath)
	if err != nil {
		log.Printf("Create %s failed: err=%s", localPath, err.Error())
		return "", err
	}
	defer file.Close()

	// 复制内容
	_, err = io.Copy(file, resp.Body)
	if err != nil {
		return "", err
	}

	return localPath, nil
}

// 创建ZIP存档
func createZipArchive(files []string, baseDir, outputPath string) error {
	zipFile, err := os.Create(outputPath)
	if err != nil {
		return err
	}
	defer zipFile.Close()

	zipWriter := zip.NewWriter(zipFile)
	defer zipWriter.Close()

	for _, file := range files {
		// 获取相对路径
		relPath, err := filepath.Rel(baseDir, file)
		if err != nil {
			return err
		}

		info, err := os.Stat(file)
		if err != nil {
			return err
		}
		// 创建ZIP文件头
		header, err := zip.FileInfoHeader(info)
		if err != nil {
			return err
		}

		// 设置正确的文件名（解决中文问题），并使用 `/` 作为路径分割符
		header.Name = filepath.ToSlash(relPath)
		// 使用DEFLATE压缩算法
		header.Method = zip.Deflate

		// 创建ZIP条目
		zipEntry, err := zipWriter.CreateHeader(header)
		if err != nil {
			return err
		}

		// 打开文件并复制内容
		fileData, err := os.ReadFile(file)
		if err != nil {
			return err
		}

		_, err = io.Copy(zipEntry, bytes.NewReader(fileData))
		if err != nil {
			return err
		}
	}

	return nil
}
