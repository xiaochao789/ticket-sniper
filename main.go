package main

import (
	"bufio"
	"bytes"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

var bufPool = sync.Pool{
	New: func() interface{} { return bytes.NewBuffer(make([]byte, 0, 4096)) },
}

const (
	baseURL   = "https://app-api.yuyuancrew.cn"
	userAgent = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/132.0.0.0 Safari/537.36 MicroMessenger/7.0.20.1781(0x6700143B) NetType/WIFI MiniProgramEnv/Windows WindowsWechat/WMPF WindowsWechat(0x63090a13) UnifiedPCWindowsWechat(0xf254171e) XWEB/18787"
	referer   = "https://servicewechat.com/wx4c8604c032bd3ef0/87/page-frame.html"
)

type Account struct {
	Prefix   string `json:"prefix"`
	Token    string `json:"token"`
	Name     string `json:"name"`
	OwnerID  string `json:"ownerId"`
	Flag     string `json:"flag"`
	HasOwner bool   `json:"hasOwner"`
	Index    int    `json:"index"`
}

type SniperResult struct {
	AccountName  string `json:"accountName"`
	Prefix       string `json:"prefix"`
	Token        string `json:"token"`
	OwnerID      string `json:"ownerId"`
	Success      bool   `json:"success"`
	AlreadyPaid  bool   `json:"alreadyPaid"`
	Message      string `json:"message"`
	OrderID      string `json:"orderId"`
	TimeCost     int64  `json:"timeCost"`
	PollCount    int64  `json:"pollCount"`
}

type SnipeStatus struct {
	Running    bool           `json:"running"`
	PollCount  int64          `json:"pollCount"`
	Results    []SniperResult `json:"results"`
	Total      int            `json:"total"`
	Skipped    []string       `json:"skipped"`
	SuccessN   int            `json:"success"`
	VipFound   bool           `json:"vipFound"`
	TicketName string         `json:"ticketName"`
	Finished   bool           `json:"finished"`
}

type AppState struct {
	mu       sync.RWMutex
	accounts []Account
	clients  map[string]*http.Client

	sniping      atomic.Bool
	stopCh       chan struct{}
	statusMu     sync.RWMutex
	status       SnipeStatus
	livePollCount atomic.Int64
}

var state = &AppState{
	clients: make(map[string]*http.Client),
}

func newFastClient() *http.Client {
	return &http.Client{
		Timeout: 10 * time.Second,
		Transport: &http.Transport{
			TLSClientConfig: &tls.Config{InsecureSkipVerify: true},
			DialContext: (&net.Dialer{
				Timeout:   5 * time.Second,
				KeepAlive: 30 * time.Second,
			}).DialContext,
			MaxIdleConns:        100,
			MaxIdleConnsPerHost: 100,
			IdleConnTimeout:     90 * time.Second,
			TLSHandshakeTimeout: 5 * time.Second,
			DisableCompression:  true,
		},
	}
}

func buildHeaders(token string) http.Header {
	return http.Header{
		"Accept":          {"*/*"},
		"Accept-Language": {"zh-CN,zh;q=0.9"},
		"Authorization":   {token},
		"Connection":      {"keep-alive"},
		"Content-Type":    {"application/json"},
		"Host":            {"app-api.yuyuancrew.cn"},
		"Referer":         {referer},
		"User-Agent":      {userAgent},
		"Xweb_xhr":        {"1"},
	}
}

func loadTokens(path string) ([]Account, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()

	var accounts []Account
	scanner := bufio.NewScanner(f)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}

		parts := strings.SplitN(line, "----", 3)
		if len(parts) < 2 {
			continue
		}

		prefix := parts[0]
		remaining := parts[1]
		if len(parts) == 3 {
			remaining = parts[1] + "----" + parts[2]
		}

		tokenParts := strings.SplitN(remaining, "----", 2)
		token := tokenParts[0]

		acc := Account{
			Prefix:   prefix,
			Token:    token,
			HasOwner: false,
			Index:    len(accounts),
		}

		if len(tokenParts) == 2 {
			info := tokenParts[1]
			infoParts := strings.SplitN(info, "|", 3)
			if len(infoParts) >= 1 {
				acc.Name = infoParts[0]
			}
			if len(infoParts) >= 2 {
				acc.OwnerID = infoParts[1]
				acc.HasOwner = acc.OwnerID != "" && acc.OwnerID != "0"
			}
			if len(infoParts) >= 3 {
				acc.Flag = infoParts[2]
			}
		}

		accounts = append(accounts, acc)
	}
	return accounts, scanner.Err()
}

func doRequest(client *http.Client, method, rawURL string, headers http.Header, body io.Reader) ([]byte, error) {
	req, err := http.NewRequest(method, rawURL, body)
	if err != nil {
		return nil, err
	}
	req.Header = headers
	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	buf := bufPool.Get().(*bytes.Buffer)
	buf.Reset()
	_, err = buf.ReadFrom(resp.Body)
	if err != nil {
		bufPool.Put(buf)
		return nil, err
	}
	result := make([]byte, buf.Len())
	copy(result, buf.Bytes())
	bufPool.Put(buf)
	return result, nil
}

// 从接口A响应中找VIP票，返回 scheduleId, ticketId, ticketName, maxBuyCount
func findVipTicket(data []byte, keyword string) (string, string, string, int, bool) {
	var raw map[string]interface{}
	if err := json.Unmarshal(data, &raw); err != nil {
		return "", "", "", 0, false
	}

	resultArr, _ := raw["result"].([]interface{})
	if len(resultArr) == 0 {
		return "", "", "", 0, false
	}

	schedule, _ := resultArr[0].(map[string]interface{})
	scheduleId := fmt.Sprintf("%v", schedule["id"])
	ticketList, _ := schedule["list"].([]interface{})

	for _, t := range ticketList {
		tm, _ := t.(map[string]interface{})
		name := fmt.Sprintf("%v", tm["name"])
		subtitle := fmt.Sprintf("%v", tm["subtitle"])
		upperKw := strings.ToUpper(keyword)
		if strings.Contains(strings.ToUpper(name), upperKw) || strings.Contains(strings.ToUpper(subtitle), upperKw) {
			id := fmt.Sprintf("%v", tm["id"])
			maxBuy := 0
			if v, ok := tm["maxBuyCount"]; ok {
				switch val := v.(type) {
				case float64:
					maxBuy = int(val)
				case string:
					fmt.Sscanf(val, "%d", &maxBuy)
				}
			}
			if maxBuy <= 0 {
				maxBuy = 1
			}
			fullName := name
			if subtitle != "<nil>" && subtitle != "" {
				fullName = name + "(" + subtitle + ")"
			}
			return scheduleId, id, fullName, maxBuy, true
		}
	}
	return "", "", "", 0, false
}

func exportSuccessOrders(results []SniperResult, ticketName string) {
	exePath, _ := os.Executable()
	dir := filepath.Dir(exePath)
	exportPath := filepath.Join(dir, "成功订单.txt")
	if _, err := os.Stat(dir); os.IsNotExist(err) {
		wd, _ := os.Getwd()
		exportPath = filepath.Join(wd, "成功订单.txt")
	}

	var lines []string
	for _, r := range results {
		if r.Success {
			lines = append(lines, fmt.Sprintf("%s----%s----%s|%s----%s", r.Prefix, r.Token, r.AccountName, r.OwnerID, r.OrderID))
		}
	}

	if len(lines) == 0 {
		return
	}

	f, err := os.OpenFile(exportPath, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0644)
	if err != nil {
		log.Printf("导出失败: %v", err)
		return
	}
	defer f.Close()

	content := strings.Join(lines, "\n") + "\n"
	if _, err := f.WriteString(content); err != nil {
		log.Printf("导出写入失败: %v", err)
	} else {
		log.Printf("成功订单已追加导出: %s (%d条)", exportPath, len(lines))
	}
}

func extractOrderId(data []byte) string {
	var resp map[string]interface{}
	if err := json.Unmarshal(data, &resp); err != nil {
		return ""
	}
	if r, ok := resp["result"]; ok && r != nil {
		if rm, ok := r.(map[string]interface{}); ok {
			if id, ok := rm["id"]; ok {
				return fmt.Sprintf("%v", id)
			}
			if id, ok := rm["orderId"]; ok {
				return fmt.Sprintf("%v", id)
			}
			if id, ok := rm["orderNo"]; ok {
				return fmt.Sprintf("%v", id)
			}
		}
		return fmt.Sprintf("%v", r)
	}
	if r, ok := resp["data"]; ok && r != nil {
		if rm, ok := r.(map[string]interface{}); ok {
			if id, ok := rm["id"]; ok {
				return fmt.Sprintf("%v", id)
			}
			if id, ok := rm["orderId"]; ok {
				return fmt.Sprintf("%v", id)
			}
		}
	}
	return ""
}

// ==================== HTTP Handlers ====================

func handleLoadAccounts(w http.ResponseWriter, r *http.Request) {
	exePath, _ := os.Executable()
	dir := filepath.Dir(exePath)
	tokenPath := filepath.Join(dir, "账号token.txt")

	if _, err := os.Stat(tokenPath); os.IsNotExist(err) {
		wd, _ := os.Getwd()
		tokenPath = filepath.Join(wd, "账号token.txt")
	}

	accounts, err := loadTokens(tokenPath)
	if err != nil {
		jsonError(w, "加载token失败: "+err.Error())
		return
	}

	state.mu.Lock()
	state.accounts = accounts
	for i := range accounts {
		key := fmt.Sprintf("acc_%d", i)
		state.clients[key] = newFastClient()
	}
	state.mu.Unlock()

	jsonOK(w, map[string]interface{}{
		"accounts": accounts,
		"count":    len(accounts),
	})
}

func handleSearchActivity(w http.ResponseWriter, r *http.Request) {
	keyword := r.URL.Query().Get("keyword")
	if keyword == "" {
		jsonError(w, "关键词不能为空")
		return
	}

	state.mu.RLock()
	if len(state.accounts) == 0 {
		state.mu.RUnlock()
		jsonError(w, "请先加载账号")
		return
	}
	token := state.accounts[0].Token
	state.mu.RUnlock()

	client := newFastClient()
	searchURL := fmt.Sprintf("%s/api/app/biz/merchant/activity/search?latitude=29.395367000000004&longitude=105.12784600000002&pageNo=1&pageSize=90&keyword=%s&platform=wechat",
		baseURL, url.QueryEscape(keyword))

	data, err := doRequest(client, "GET", searchURL, buildHeaders(token), nil)
	if err != nil {
		jsonError(w, "搜索失败: "+err.Error())
		return
	}

	w.Header().Set("Content-Type", "application/json")
	w.Write(data)
}

func handleWarmup(w http.ResponseWriter, r *http.Request) {
	state.mu.RLock()
	accounts := make([]Account, len(state.accounts))
	copy(accounts, state.accounts)
	state.mu.RUnlock()

	if len(accounts) == 0 {
		jsonError(w, "请先加载账号")
		return
	}

	var wg sync.WaitGroup
	for i, acc := range accounts {
		wg.Add(1)
		go func(idx int, a Account) {
			defer wg.Done()
			key := fmt.Sprintf("acc_%d", idx)
			state.mu.RLock()
			client, ok := state.clients[key]
			state.mu.RUnlock()
			if !ok {
				client = newFastClient()
				state.mu.Lock()
				state.clients[key] = client
				state.mu.Unlock()
			}
			pingURL := baseURL + "/api/app/biz/merchant/activity/tickets?activityId=warmup"
			doRequest(client, "GET", pingURL, buildHeaders(a.Token), nil)
		}(i, acc)
	}
	wg.Wait()
	jsonOK(w, map[string]interface{}{"message": "连接预热完成", "count": len(accounts)})
}

func handleSnipe(w http.ResponseWriter, r *http.Request) {
	var req struct {
		ActivityID    string `json:"activityId"`
		TicketKeyword string `json:"ticketKeyword"`
		BuyCount      int    `json:"buyCount"`
	}

	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		jsonError(w, "参数错误: "+err.Error())
		return
	}

	if !state.sniping.CompareAndSwap(false, true) {
		jsonError(w, "正在抢购中，请勿重复操作")
		return
	}

	state.mu.RLock()
	accounts := make([]Account, len(state.accounts))
	copy(accounts, state.accounts)
	state.mu.RUnlock()

	var validAccounts []Account
	var invalidNames []string
	for _, acc := range accounts {
		if acc.HasOwner && acc.OwnerID != "" && acc.OwnerID != "0" {
			validAccounts = append(validAccounts, acc)
		} else {
			invalidNames = append(invalidNames, acc.Name)
		}
	}

	if len(validAccounts) == 0 {
		state.sniping.Store(false)
		jsonError(w, "没有可用账号（全部缺少观影人）")
		return
	}

	stopCh := make(chan struct{})
	state.mu.Lock()
	state.stopCh = stopCh
	state.mu.Unlock()

	state.livePollCount.Store(0)
	state.statusMu.Lock()
	state.status = SnipeStatus{
		Running: true,
		Total:   len(validAccounts),
		Skipped: invalidNames,
		Results: make([]SniperResult, len(validAccounts)),
	}
	state.statusMu.Unlock()

	// 后台启动抢购
	go func() {
		defer state.sniping.Store(false)

		var pollCount atomic.Int64
		results := make([]SniperResult, len(validAccounts))
		var wg sync.WaitGroup

		ticketURL := fmt.Sprintf("%s/api/app/biz/merchant/activity/tickets?activityId=%s", baseURL, req.ActivityID)
		ticketKeyword := req.TicketKeyword
		if ticketKeyword == "" {
			ticketKeyword = "VIP"
		}

		startTime := time.Now()

		// 多goroutine并发轮询接口A，最多用5个账号同时探测
		pollWorkers := len(validAccounts)
		if pollWorkers > 5 {
			pollWorkers = 5
		}

		type ticketInfo struct {
			scheduleId string
			ticketId   string
			ticketName string
			maxBuy     int
		}

		var discovered ticketInfo
		foundCh := make(chan struct{})
		var discoverOnce sync.Once
		var pollWg sync.WaitGroup

		for pi := 0; pi < pollWorkers; pi++ {
			pollWg.Add(1)
			go func(workerIdx int) {
				defer pollWg.Done()

				acc := validAccounts[workerIdx]
				key := fmt.Sprintf("acc_%d", acc.Index)
				state.mu.RLock()
				client, ok := state.clients[key]
				state.mu.RUnlock()
				if !ok {
					client = newFastClient()
				}
				headers := buildHeaders(acc.Token)

				for {
					select {
					case <-stopCh:
						return
					case <-foundCh:
						return
					default:
					}

					cnt := pollCount.Add(1)
					state.livePollCount.Store(cnt)

					data, err := doRequest(client, "GET", ticketURL, headers, nil)
					if err != nil {
						log.Printf("[接口A] 探测线程%d 第%d次轮询 请求失败: %v", workerIdx, cnt, err)
						continue
					}

					if cnt%50 == 0 {
						log.Printf("[接口A] 总轮询%d次 (探测线程%d)", cnt, workerIdx)
					}

					sid, tid, tname, mb, found := findVipTicket(data, ticketKeyword)
					if found {
						discoverOnce.Do(func() {
							discovered = ticketInfo{sid, tid, tname, mb}
							log.Printf("[接口A] ★★★ 探测线程%d 发现VIP票! 票档: %s, ticketId: %s, scheduleId: %s, 最大购票数: %d ★★★",
								workerIdx, tname, tid, sid, mb)
							state.statusMu.Lock()
							state.status.VipFound = true
							state.status.TicketName = tname
							state.statusMu.Unlock()
							close(foundCh)
						})
						return
					}
				}
			}(pi)
		}

		// 等待发现票或停止
		select {
		case <-foundCh:
		case <-stopCh:
			pollWg.Wait()
			state.statusMu.Lock()
			state.status.Running = false
			state.status.Finished = true
			state.status.Results = results
			state.statusMu.Unlock()
			return
		}

		pollWg.Wait()

		scheduleId := discovered.scheduleId
		ticketId := discovered.ticketId
		ticketName := discovered.ticketName
		maxBuy := discovered.maxBuy

		// VIP票已发现，全部账号循环下单直到成功或手动停止
		if req.BuyCount > 0 {
			if req.BuyCount < maxBuy {
				maxBuy = req.BuyCount
			}
		}
		log.Printf("实际购票数量: %d", maxBuy)
		var orderRound atomic.Int64

		for i, acc := range validAccounts {
			wg.Add(1)
			go func(idx int, a Account) {
				defer wg.Done()

				key := fmt.Sprintf("acc_%d", a.Index)
				state.mu.RLock()
				client, ok := state.clients[key]
				state.mu.RUnlock()
				if !ok {
					client = newFastClient()
				}

				orderBody := fmt.Sprintf(
					`{"name":"","number":%d,"phone":"","activityId":"%s","bannerId":"2020387143719002114","ownerList":["%s"],"scheduleId":"%s","ticketId":"%s"}`,
					maxBuy, req.ActivityID, a.OwnerID, scheduleId, ticketId,
				)
				orderURL := baseURL + "/api/app/biz/order/create"
				accHeaders := buildHeaders(a.Token)

				for {
					select {
					case <-stopCh:
						results[idx] = SniperResult{
							AccountName: a.Name,
							Prefix:      a.Prefix,
							Token:       a.Token,
							OwnerID:     a.OwnerID,
							Success:     false,
							Message:     "手动停止",
							TimeCost:    0,
							PollCount:   pollCount.Load(),
						}
						return
					default:
					}

					round := orderRound.Add(1)
					orderStart := time.Now()
					respData, err := doRequest(client, "POST", orderURL, accHeaders, strings.NewReader(orderBody))
					cost := time.Since(orderStart).Milliseconds()

					if err != nil {
						log.Printf("[接口B] 第%d轮 %s 失败: %v (%dms)", round, a.Name, err, cost)
						continue
					}

					respStr := string(respData)
					success := strings.Contains(respStr, `"code":"200"`) || strings.Contains(respStr, `"success":true`)
					alreadyOrdered := strings.Contains(respStr, "未支付")

					if success || alreadyOrdered {
						if success {
							log.Printf("[接口B] ★ %s 成功! 耗时%dms", a.Name, cost)
						} else {
							log.Printf("[接口B] ★ %s 已有未支付订单 (%dms)", a.Name, cost)
						}
						orderId := extractOrderId(respData)
						results[idx] = SniperResult{
							AccountName: a.Name,
							Prefix:      a.Prefix,
							Token:       a.Token,
							OwnerID:     a.OwnerID,
							Success:     true,
							AlreadyPaid: alreadyOrdered,
							Message:     respStr,
							OrderID:     orderId,
							TimeCost:    cost,
							PollCount:   pollCount.Load(),
						}
						return
					}

					if round%50 == 0 {
						log.Printf("[接口B] %s 第%d轮仍在重试 (%dms)", a.Name, round, cost)
					}

					results[idx] = SniperResult{
						AccountName: a.Name,
						Prefix:      a.Prefix,
						Token:       a.Token,
						OwnerID:     a.OwnerID,
						Success:     false,
						Message:     respStr,
						TimeCost:    cost,
						PollCount:   pollCount.Load(),
					}
				}
			}(i, acc)
		}

		wg.Wait()

		totalCost := time.Since(startTime).Milliseconds()
		successCount := 0
		for _, r := range results {
			if r.Success {
				successCount++
			}
		}

		state.statusMu.Lock()
		state.status = SnipeStatus{
			Running:    false,
			PollCount:  pollCount.Load(),
			Results:    results,
			Total:      len(validAccounts),
			Skipped:    invalidNames,
			SuccessN:   successCount,
			VipFound:   true,
			TicketName: ticketName,
			Finished:   true,
		}
		state.statusMu.Unlock()

		log.Printf("抢购完成: 轮询%d次, 总耗时%dms, 成功%d/%d, 票档: %s",
			pollCount.Load(), totalCost, successCount, len(validAccounts), ticketName)

		// 导出成功订单
		if successCount > 0 {
			exportSuccessOrders(results, ticketName)
		}
	}()

	jsonOK(w, map[string]interface{}{
		"message": "抢购已启动，正在轮询等待VIP票...",
		"total":   len(validAccounts),
		"skipped": invalidNames,
	})
}

func handleSnipeStatus(w http.ResponseWriter, r *http.Request) {
	state.statusMu.RLock()
	s := state.status
	state.statusMu.RUnlock()
	live := state.livePollCount.Load()
	if live > s.PollCount {
		s.PollCount = live
	}
	jsonOK(w, s)
}

func handleSnipeStop(w http.ResponseWriter, r *http.Request) {
	state.mu.RLock()
	ch := state.stopCh
	state.mu.RUnlock()

	if ch != nil {
		select {
		case <-ch:
		default:
			close(ch)
		}
	}
	jsonOK(w, map[string]interface{}{"message": "已停止"})
}

func jsonOK(w http.ResponseWriter, data interface{}) {
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]interface{}{
		"code": 200,
		"data": data,
	})
}

func jsonError(w http.ResponseWriter, msg string) {
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]interface{}{
		"code":    500,
		"message": msg,
	})
}

func main() {
	mux := http.NewServeMux()

	mux.HandleFunc("/api/accounts/load", handleLoadAccounts)
	mux.HandleFunc("/api/activity/search", handleSearchActivity)
	mux.HandleFunc("/api/warmup", handleWarmup)
	mux.HandleFunc("/api/snipe", handleSnipe)
	mux.HandleFunc("/api/snipe/status", handleSnipeStatus)
	mux.HandleFunc("/api/snipe/stop", handleSnipeStop)

	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/" {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		exePath, _ := os.Executable()
		dir := filepath.Dir(exePath)
		htmlPath := filepath.Join(dir, "index.html")
		if _, err := os.Stat(htmlPath); os.IsNotExist(err) {
			wd, _ := os.Getwd()
			htmlPath = filepath.Join(wd, "index.html")
		}
		http.ServeFile(w, r, htmlPath)
	})

	fmt.Println("========================================")
	fmt.Println("  抢购系统已启动")
	fmt.Println("  打开浏览器访问: http://localhost:8848")
	fmt.Println("========================================")

	if err := http.ListenAndServe(":8848", mux); err != nil {
		log.Fatal("启动失败:", err)
	}
}
