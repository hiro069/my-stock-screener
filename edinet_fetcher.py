import requests
import json
from datetime import datetime, timedelta
import os
import zipfile
import glob
import time
from dotenv import load_dotenv

# ==============================================================================
# EDINET API データ取得プログラム（Macローカル ＆ GitHubクラウド両対応版）
# ==============================================================================

# ローカル実行時は.envから、GitHub実行時は暗号化Secretsから環境変数を安全に読み込む
load_dotenv()
EDINET_API_KEY = os.environ.get("EDINET_API_KEY")

if not EDINET_API_KEY:
    print("【エラー】EDINET_API_KEY が設定されていません。")
    exit(1)

DOCUMENT_LIST_API_URL = "https://api.edinet-fsa.go.jp/api/v2/documents.json"
DOCUMENT_GET_API_URL = "https://api.edinet-fsa.go.jp/api/v2/documents/"

def get_document_list(target_date):
    params = {"date": target_date, "type": 2, "Subscription-Key": EDINET_API_KEY}
    try:
        response = requests.get(DOCUMENT_LIST_API_URL, params=params, verify=True, timeout=30)
        response.raise_for_status()
        data = response.json()
        if data["metadata"]["status"] == "200":
            return data["results"]
    except Exception as e:
        print(f"通信エラー ({target_date}): {e}")
    return []

def extract_target_companies(documents, target_doc_type_code="120"):
    target_docs = []
    for doc in documents:
        if doc.get("docTypeCode") == target_doc_type_code and doc.get("secCode"):
            sec_code_4digit = str(doc.get("secCode"))[:4]
            target_docs.append({
                "docID": doc["docID"],
                "ticker": sec_code_4digit,
                "name": doc.get("filerName"),
                "title": doc.get("docDescription"),
                "submitDate": doc.get("submitDateTime", "")[:10]
            })
    return target_docs

def download_document(doc_id, save_dir="downloads"):
    if not os.path.exists(save_dir):
        os.makedirs(save_dir)
    save_path = os.path.join(save_dir, f"{doc_id}.zip")
    if os.path.exists(save_path):
        return save_path
        
    url = f"{DOCUMENT_GET_API_URL}{doc_id}"
    params = {"type": 5, "Subscription-Key": EDINET_API_KEY}
    try:
        response = requests.get(url, params=params, verify=True, stream=True, timeout=60)
        response.raise_for_status()
        with open(save_path, "wb") as f:
            for chunk in response.iter_content(chunk_size=8192):
                f.write(chunk)
        return save_path
    except Exception as e:
        print(f"  ダウンロード失敗 [{doc_id}]: {e}")
        return None

def extract_financial_data(extract_dir):
    csv_pattern = os.path.join(extract_dir, "**", "*.csv")
    csv_files = glob.glob(csv_pattern, recursive=True)
    
    fin = {
        "sales": None, "prev_sales": None,
        "profit": None, "prev_profit": None,
        "op_cf": None, "equity_ratio": None, "cash": None
    }
    
    for target_csv in csv_files:
        try:
            with open(target_csv, 'r', encoding='utf-16') as f:
                for line in f:
                    if "TextBlock" in line:
                        continue
                    cols = line.strip().split('\t')
                    if not cols:
                        continue
                    val_str = cols[-1].replace('"', '').strip()
                    
                    if val_str.lstrip('-').isdigit():
                        val = int(val_str)
                        if "CurrentYearDuration" in line or "CurrentYearInstant" in line:
                            if ("NetSales" in line or "OperatingRevenue" in line) and fin["sales"] is None:
                                fin["sales"] = val
                            elif "OperatingIncome" in line and fin["profit"] is None:
                                fin["profit"] = val
                            elif "CashFlowsFromOperatingActivities" in line and fin["op_cf"] is None:
                                fin["op_cf"] = val
                            elif "CashAndCashEquivalents" in line and fin["cash"] is None:
                                fin["cash"] = val
                        elif "Prior1YearDuration" in line:
                            if ("NetSales" in line or "OperatingRevenue" in line) and fin["prev_sales"] is None:
                                fin["prev_sales"] = val
                            elif "OperatingIncome" in line and fin["prev_profit"] is None:
                                fin["prev_profit"] = val
                    else:
                        try:
                            fval = float(val_str)
                            if "EquityToAssetRatio" in line and "CurrentYearInstant" in line and fin["equity_ratio"] is None:
                                fin["equity_ratio"] = round(fval * 100, 1) if fval < 1.0 else round(fval, 1)
                        except ValueError:
                            pass
        except Exception:
            continue
            
    return fin

def save_for_dashboard(new_data):
    db_file = "edinet_database.json"
    existing_data = []
    
    if os.path.exists(db_file):
        try:
            with open(db_file, "r", encoding="utf-8") as f:
                existing_data = json.load(f)
        except Exception:
            existing_data = []

    merged_dict = {item["ticker"]: item for item in existing_data}
    for item in new_data:
        merged_dict[item["ticker"]] = item

    all_saved_data = list(merged_dict.values())

    with open(db_file, "w", encoding="utf-8") as f:
        json.dump(all_saved_data, f, ensure_ascii=False, indent=4)

    js_content = f"window.EDINET_LIVE_DATA = {json.dumps(all_saved_data, ensure_ascii=False, indent=4)};"
    with open("reports_data.js", "w", encoding="utf-8") as f:
        f.write(js_content)
        
    return len(all_saved_data)

def main():
    print("🚀 EDINET クラウド＆ローカル自動収集を開始します...")
    all_target_reports = []
    today = datetime.today()
    
    for days_ago in range(1, 11):
        check_date = today - timedelta(days=days_ago)
        if check_date.weekday() in [5, 6]:
            continue
            
        date_str = check_date.strftime("%Y-%m-%d")
        print(f"📅 {date_str} の提出書類を検索中...")
        docs = get_document_list(date_str)
        
        if docs:
            reports = extract_target_companies(docs)
            if reports:
                print(f"   => {len(reports)} 社の有価証券報告書を発見！")
                all_target_reports.extend(reports)
                
        if len(all_target_reports) >= 10:
            break
        time.sleep(0.5)

    if not all_target_reports:
        print("直近で新規の有価証券報告書が見つかりませんでした。")
        # 初回起動時にファイルが存在しないエラーを防ぐため空でも保存処理を呼ぶ
        save_for_dashboard([])
        return

    target_list = all_target_reports[:10]
    for i, company in enumerate(target_list, 1):
        print(f"[{i}/{len(target_list)}] {company['name']} ({company['ticker']}) を処理中...")
        zip_path = download_document(company['docID'])
        if zip_path:
            extract_dir = zip_path.replace(".zip", "_extracted")
            if not os.path.exists(extract_dir):
                try:
                    with zipfile.ZipFile(zip_path, 'r') as zip_ref:
                        zip_ref.extractall(extract_dir)
                except Exception:
                    continue
            company["financials"] = extract_financial_data(extract_dir)

    total_count = save_for_dashboard(target_list)
    print(f"🎉 完了！合計 {total_count} 社分のデータが更新されました。")

if __name__ == "__main__":
    main()