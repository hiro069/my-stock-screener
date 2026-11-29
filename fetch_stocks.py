"""
日本株かんたんナビ：データ自動収集スクリプト（完全無料・セキュリティ配慮版）
-------------------------------------------------------------------------
- yfinance を利用して、日経225主力株＋厳選中小型・小型成長株（約265社）の
  株価・テクニカル指標（200日線・RSI・出来高）・ファンダメンタルズ（業績・財務・CF・配当）
  を自動取得し、data/stocks.json に保存します。
- APIキーや個人情報（メールアドレス等）は一切使用・出力しません。
- Python 3.9〜3.13 / yfinance 0.2.50以降 動作確認済み構成。

使い方（Macのターミナル）：
  1. 初回テスト（代表的な20社だけ約30秒で動作確認）：
       python3 fetch_stocks.py --limit 20
  2. 本番フル実行（全約265社・約3〜6分）：
       python3 fetch_stocks.py
"""

import argparse
import json
import math
import os
import time
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Optional, Tuple

import numpy as np
import pandas as pd
import yfinance as yf

# =============================================================================
# 1. 取得対象銘柄マスタ（証券コード: (日本語社名, 業種, ひとこと事業紹介)）
#    先頭20社に全コース（バリュー・成長・小型株・高配当・お宝）の代表株を配置し、
#    --limit 20 のお試しテストでも全機能をすぐ体験できるようにしています。
# =============================================================================
JP_STOCK_MASTER: Dict[str, Tuple[str, str, str]] = {
    # --- 先頭20社：全コースお試し代表銘柄（テスト時にも全コース動作） ---
    "7203": ("トヨタ自動車", "自動車", "世界販売トップの自動車メーカー。ハイブリッド車の圧倒的強みと稼ぐ力が魅力です。"),
    "9432": ("NTT", "通信", "国内最大手の通信インフラ企業。100株2万円以下で買える初心者の定番株です。"),
    "5401": ("日本製鉄", "鉄鋼", "国内最大手の鉄鋼メーカー。割安水準と高い配当利回りが注目されています。"),
    "4023": ("クレハ", "化学", "「NEWクレラップ」やEV電池向け素材を製造。手元現金が厚い割安候補です。"),
    "6036": ("KeePer技研", "サービス", "車のコーティング専門店「キーパーラボ」を展開。連続増収と鉄壁財務の優等生です。"),
    "3697": ("SHIFT", "IT・ソフト", "ソフトウェアの品質保証・テスト代行で国内トップ。高い売上成長が続いています。"),
    "3064": ("モノタロウ", "ネット通販", "工場・工事現場向けの資材や工具をネット販売。高いROEと連続成長が武器です。"),
    "9436": ("沖縄セルラー電話", "通信", "沖縄で高シェアのau系通信会社。鉄壁の財務体質と連続増配が魅力です。"),
    "1605": ("INPEX", "エネルギー", "日本最大の石油・天然ガス開発企業。頑丈な財務と高配当が魅力のバリュー株です。"),
    "8058": ("三菱商事", "総合商社", "エネルギー・食品・ローソンなど世界中で幅広く稼ぐ国内最大級の総合商社です。"),
    "9433": ("KDDI", "通信", "au通信と金融・DXを展開。20期超の連続増配を続ける高配当優良株です。"),
    "6758": ("ソニーグループ", "エンタメ・電機", "ゲーム・音楽・映画とスマホ用画像センサー世界首位のグローバル優良企業です。"),
    "8306": ("三菱UFJ FG", "銀行業", "日本最大のメガバンクグループ。国内外で幅広い金融サービスを展開します。"),
    "6532": ("ベイカレント", "コンサル", "日本発の総合コンサルティング大手。DX支援で高い利益率と成長力を誇ります。"),
    "7974": ("任天堂", "ゲーム", "マリオ・ゼルダなど世界的IPと無借金に近い潤沢な現金を持つゲーム大手です。"),
    "2413": ("エムスリー", "医療IT", "医師向け情報サイト「m3.com」を運営。医療DXの代表格です。"),
    "3984": ("ユーザーローカル", "IT・AI", "AI・SNSビッグデータ分析ツールを展開。高い利益率と無借金に近い財務が魅力の小型成長株です。"),
    "4493": ("サイバーセキュリティクラウド", "セキュリティ", "国産Webセキュリティサービスを月額課金で展開する小型の連続高成長株です。"),
    "2930": ("北の達人コーポレーション", "化粧品・通販", "悩み特化型の化粧品・健康食品をネット通販で展開。100株2万円前後から狙える小型株です。"),
    "7187": ("ジェイリース", "金融・保証", "賃貸住宅の家賃債務保証を全国展開。高配当と成長を両立する小型株です。"),

    # --- 厳選小型成長株・中小型のお宝株（時価総額300億円以下〜中堅クラス） ---
    "3655": ("ブレインパッド", "IT・AI", "データ活用・AI導入支援の草分け企業。企業のDX需要を追い風に成長を狙う小型株です。"),
    "3356": ("テリロジーHD", "セキュリティ", "海外の最新ネットワーク・セキュリティ製品を輸入販売するIT小型株です。"),
    "6033": ("エクストリーム", "ゲーム・IT", "ゲーム・IT分野のデジタル人材支援と自社タイトル開発を展開する小型株です。"),
    "3925": ("ダブルスタンダード", "IT・データ", "企業向けビッグデータの自動整理・名寄せシステムが強みの高収益小型株です。"),
    "4053": ("Sun Asterisk", "IT・DX", "企業のデジタル新規事業開発を支援するDXスタジオ。若手エンジニアが豊富です。"),
    "4168": ("ヤプリ", "IT・ソフト", "プログラミング不要でスマホアプリを作れるプラットフォームを提供する小型SaaS企業です。"),
    "4390": ("アイ・ピー・エス", "通信・医療", "フィリピン向け国際通信回線と国内医療事業を展開する高成長の中小型株です。"),
    "4449": ("ギフティ", "IT・サービス", "スマホで贈れるeギフト基盤で国内トップクラス。導入企業数が拡大中です。"),
    "4475": ("HENNGE", "セキュリティ", "クラウド利用時のセキュリティ管理サービス「HENNGE One」を展開するSaaS小型株です。"),
    "4880": ("セルソース", "医療・バイオ", "整形外科向けの再生医療関連サービスを展開する高収益の小型成長株です。"),
    "6196": ("ストライク", "M&A仲介", "中小企業の事業承継・M&A仲介大手。高いROEとキャッシュ創出力が特長です。"),
    "6560": ("エル・ティー・エス", "IT・コンサル", "企業の業務改革とDX推進を伴走支援する小型コンサル企業です。"),
    "6564": ("ミダックHD", "環境・廃棄物", "産業廃棄物の収集運搬から最終処分まで一貫対応する高利益率の小型株です。"),
    "7033": ("マネジメントソリューションズ", "コンサル", "大企業のプロジェクト管理（PMO）支援に特化した成長小型株です。"),
    "7047": ("ポート", "IT・人材", "就活・リフォーム・カードローンなど成約課金型メディアを運営する急成長小型株です。"),
    "7094": ("NexTone", "エンタメ・権利", "音楽著作権管理とデジタル配信を展開。サブスク音楽の普及が追い風の小型株です。"),
    "147A": ("ソラコム", "IT・IoT", "IoT機器をつなぐ通信プラットフォームをグローバル展開する新興成長株です。"),
    "151A": ("ダイブ", "人材・観光", "観光施設向けの人材派遣「リゾートバイト」を主力とする小型成長株です。"),
    "215A": ("タイミー", "IT・人材", "スキマバイトアプリ「タイミー」を運営。急拡大する労働市場のプラットフォーム株です。"),
    "3962": ("チェンジHD", "IT・ふるさと納税", "自治体DXと「ふるさとチョイス」を展開する中小型株です。"),
    "4011": ("ヘッドウォータース", "IT・AI", "生成AIやエッジAIの企業向け導入支援に特化した小型AI関連株です。"),
    "5246": ("ELEMENTS", "IT・AI", "オンライン本人確認サービス「LIQUID eKYC」で高シェアを誇る小型AI株です。"),
    "5595": ("QPS研究所", "宇宙・衛星", "九州大学発の小型SAR衛星を開発・運用する宇宙ベンチャー小型株です。"),
    "9552": ("M&A総研HD", "M&A仲介", "AIマッチングを活用したスピード型M&A仲介で急成長した企業です。"),
    "3993": ("PKSHA Technology", "IT・AI", "東大発のAIアルゴリズム開発企業。コールセンターや金融向けAIで成長中です。"),
    "4384": ("ラクスル", "IT・印刷", "印刷・物流・広告のシェアリングプラットフォームを展開する成長株です。"),
    "4480": ("メドレー", "医療IT", "医療介護の人材採用システム「ジョブメドレー」とオンライン診療を展開しています。"),
    "7085": ("カーブスHD", "ヘルスケア", "女性向け30分フィットネス「カーブス」を全国展開する高収益ストック型企業です。"),
    "3498": ("霞ヶ関キャピタル", "不動産・物流", "冷凍冷蔵倉庫やホテル開発を手がける高成長不動産コンサル企業です。"),
    "8923": ("トーセイ", "不動産", "首都圏の中古ビル再生と不動産ファンドを展開する割安・高配当寄りの中小型株です。"),
    "7575": ("日本ライフライン", "医療機器", "心臓ペースメーカーなど専門医療機器の商社・メーカー。高い利益率と配当が魅力です。"),
    "2124": ("JACリクルートメント", "人材", "ハイクラス・外資系転職支援に強み。極めて高いROEと配当利回りが特長です。"),
    "2170": ("リンクアンドモチベーション", "コンサル", "組織改善クラウド「モチベーションクラウド」を展開する成長企業です。"),
    "2175": ("エス・エム・エス", "医療IT", "介護・医療分野の人材紹介と経営支援クラウド「カイポケ」を運営しています。"),
    "3923": ("ラクス", "IT・ソフト", "経費精算「楽楽精算」など中小企業向けクラウドを展開する国内SaaS大手です。"),
    "4443": ("Sansan", "IT・ソフト", "法人向け名刺管理・請求書クラウドで圧倒的シェアを持つ成長株です。"),
    "4478": ("フリー", "IT・ソフト", "中小企業向けのクラウド会計・人事労務ソフト「freee」を展開しています。"),
    "4483": ("JMDC", "医療IT", "健康保険組合の医療ビッグデータを活用したヘルスケアデータ企業です。"),
    "6200": ("インソース", "教育・人材", "企業向け社会人研修とITシステムを展開。高い営業利益率と連続成長が強みです。"),
    "7867": ("タカラトミー", "玩具", "トミカ・プラレール・ポケモン玩具を展開。海外展開と大人向け商品で好調です。"),
    "3038": ("神戸物産", "小売・食品", "「業務スーパー」を全国展開。自社工場製造による低価格と連続成長が武器です。"),
    "2782": ("セリア", "小売", "100円ショップ大手。POSデータ活用による高い利益率と好財務が特長です。"),
    "3778": ("さくらインターネット", "IT・クラウド", "国産クラウドと生成AI向けGPUデータセンターを展開する注目株です。"),
    "8174": ("日本瓦斯", "エネルギー", "関東圏を中心にLPガス・都市ガス・電力を提供。DX化と配当還元に積極的です。"),

    # --- 日経225主力株（日本の代表的大企業） ---
    "1332": ("ニッスイ", "水産・食品", "冷凍食品や水産加工の大手。海外水産事業とファインケミカルも展開しています。"),
    "1721": ("コムシスHD", "通信建設", "NTT系通信インフラ工事の最大手。安定した受注と株主還元が強みです。"),
    "1801": ("大成建設", "建設", "スーパーゼネコン大手。大型ビル・インフラ建設を手がけています。"),
    "1802": ("大林組", "建設", "スーパーゼネコン大手。国内外の大型建築や再生エネ事業を展開しています。"),
    "1803": ("清水建設", "建設", "スーパーゼネコン大手。建築分野に強みを持ちます。"),
    "1808": ("長谷工コーポレーション", "建設", "マンション建設で国内圧倒的トップ。高配当銘柄としても人気です。"),
    "1812": ("鹿島建設", "建設", "スーパーゼネコン大手。超高層ビルや土木、国内外の不動産開発に強みがあります。"),
    "1925": ("大和ハウス工業", "住宅・不動産", "戸建て住宅・物流施設・商業施設を幅広く展開する総合住宅メーカー大手です。"),
    "1928": ("積水ハウス", "住宅", "戸建て・賃貸住宅の最大手。米国事業拡大と手厚い配当が魅力です。"),
    "1963": ("日揮HD", "プラント", "LNGなど海外大型エネルギー・環境プラント建設の世界的大手です。"),
    "2002": ("日清製粉グループ本社", "食品", "国内製粉最大手。パスタや冷凍食品など安定した食インフラを担います。"),
    "2269": ("明治HD", "食品", "乳製品・菓子・医薬品を展開。ヨーグルトやチョコなど強いブランドを持ちます。"),
    "2282": ("日本ハム", "食品", "食肉加工・販売の国内最大手。シャウエッセンなど定番商品が強みです。"),
    "2432": ("ディー・エヌ・エー", "IT・エンタメ", "ゲーム・ライブ配信・スポーツ・ヘルスケアを展開するIT企業です。"),
    "2501": ("サッポロHD", "飲料", "ビール・食品飲料に加え、恵比寿ガーデンプレイスなど不動産事業も保有しています。"),
    "2502": ("アサヒグループHD", "飲料", "スーパードライを軸に欧州・豪州でも高いシェアを持つグローバル飲料大手です。"),
    "2503": ("キリンHD", "飲料・医薬", "ビール飲料と医薬・ヘルスサイエンス事業を展開しています。"),
    "2768": ("双日", "総合商社", "自動車・航空・エネルギー・肥料などに強みを持つ総合商社です。"),
    "2801": ("キッコーマン", "食品", "しょうゆ世界最大手。海外売上比率が高く長期成長を続けています。"),
    "2802": ("味の素", "食品・半導体素材", "調味料に加え、半導体パッケージ用絶縁フィルム（ABF）で世界トップシェアです。"),
    "2871": ("ニチレイ", "食品・物流", "冷凍食品と低温物流の国内トップ。安定した収益基盤を持ちます。"),
    "2914": ("JT", "食品・たばこ", "国内外のたばこ・加工食品を展開。国内屈指の高配当銘柄として知られます。"),
    "3086": ("J.フロント リテイリング", "百貨店", "大丸・松坂屋・パルコを運営。インバウンド需要の恩恵を受けやすいです。"),
    "3092": ("ZOZO", "ネット通販", "ファッション通販「ZOZOTOWN」を運営。極めて高いROEと利益率が特長です。"),
    "3099": ("三越伊勢丹HD", "百貨店", "国内百貨店最大手。伊勢丹新宿本店など強い店舗網を持ちます。"),
    "3289": ("東急不動産HD", "不動産", "渋谷再開発やオフィス・商業施設・再エネを展開する総合不動産大手です。"),
    "3382": ("セブン＆アイHD", "小売", "国内外でセブン-イレブンを展開する世界最大級のコンビニグループです。"),
    "3401": ("帝人", "素材・ヘルスケア", "高機能繊維・複合材料と在宅医療などのヘルスケアを展開しています。"),
    "3402": ("東レ", "素材", "航空機向け炭素繊維で世界トップシェアを誇る総合化学・素材メーカーです。"),
    "3405": ("クラレ", "化学", "光学用ポバールフィルムなど世界トップシェアのニッチ素材を多数持ちます。"),
    "3407": ("旭化成", "化学・住宅", "ヘーベルハウス、電池セパレータ、医薬・医療機器の3本柱で稼ぐ総合企業です。"),
    "3436": ("SUMCO", "半導体素材", "半導体用シリコンウエハーで世界トップクラスの大手メーカーです。"),
    "3659": ("ネクソン", "ゲーム", "オンラインゲーム世界大手。PC・モバイルの人気長期タイトルを多数保有します。"),
    "3861": ("王子HD", "製紙", "国内製紙最大手。段ボール・包装資材や海外パルプ事業を展開しています。"),
    "3863": ("日本製紙", "製紙", "製紙国内2位。紙パッケージやバイオマス発電などの育成を進めています。"),
    "4004": ("レゾナックHD", "化学・半導体素材", "半導体後工程材料で世界トップクラスのシェアを持つ化学メーカーです。"),
    "4005": ("住友化学", "化学", "石油化学・医薬・情報電子材料を展開する総合化学大手です。"),
    "4021": ("日産化学", "化学", "半導体材料や農薬など高利益率の機能性化学に特化した優良企業です。"),
    "4042": ("東ソー", "化学", "塩ビ・苛性ソーダとバイオサイエンスなどの機能商品を両輪とする化学大手です。"),
    "4043": ("トクヤマ", "化学", "半導体用多結晶シリコンやセメント、放熱材を手がける化学メーカーです。"),
    "4061": ("デンカ", "化学", "電子先端プロダクツやワクチンなどのライフイノベーションを展開しています。"),
    "4062": ("イビデン", "電子部品", "AIサーバー向け高性能ICパッケージ基板で世界トップクラスです。"),
    "4063": ("信越化学工業", "化学・半導体素材", "塩ビ樹脂と半導体シリコンウエハーで世界首位。鉄壁の財務を誇ります。"),
    "4151": ("協和キリン", "医薬品", "バイオ抗体医薬に強みを持つキリン系の製薬大手です。"),
    "4183": ("三井化学", "化学", "自動車向け樹脂やメガネレンズ材料などモビリティ・ヘルスケア領域に強みです。"),
    "4188": ("三菱ケミカルグループ", "化学", "国内最大の総合化学メーカー。産業ガスや機能性材料を展開しています。"),
    "4208": ("UBE", "化学", "ナイロン樹脂や電池材料などスペシャリティ化学へ構造転換中です。"),
    "4307": ("野村総合研究所", "IT・コンサル", "国内最大級のITコンサル・システム開発企業。金融・流通向けに盤石の基盤です。"),
    "4324": ("電通グループ", "広告", "国内外で広告・デジタルマーケティングを展開する大手グループです。"),
    "4385": ("メルカリ", "IT・フリマ", "フリマアプリ国内最大手。金融（メルペイ）や米国事業も展開しています。"),
    "4452": ("花王", "日用品", "洗剤・化粧品など国内日用品トップ。30期超の連続増配実績を持ちます。"),
    "4502": ("武田薬品工業", "医薬品", "国内製薬最大手。グローバルで消化器・希少疾患などの新薬を展開しています。"),
    "4503": ("アステラス製薬", "医薬品", "がん領域や眼科領域のグローバル新薬を展開する製薬大手です。"),
    "4506": ("住友ファーマ", "医薬品", "精神神経・がん領域などを手がける製薬会社です。"),
    "4507": ("塩野義製薬", "医薬品", "感染症薬やHIV薬のロイヤリティ収入が強みの高収益製薬会社です。"),
    "4519": ("中外製薬", "医薬品", "ロシュ傘下で独自の抗体創薬技術を持つ国内トップ級の高収益製薬企業です。"),
    "4523": ("エーザイ", "医薬品", "アルツハイマー病治療薬「レケンビ」など神経・がん領域に強みがあります。"),
    "4543": ("テルモ", "医療機器", "カテーテルなど心臓血管分野で世界展開する医療機器大手です。"),
    "4568": ("第一三共", "医薬品", "がん治療薬（ADC技術）「エンハーツ」で世界的成長を遂げる製薬大手です。"),
    "4578": ("大塚HD", "医薬品・食品", "ポカリスエットやカロリーメイトと中枢神経向け医薬品を両輪としています。"),
    "4661": ("オリエンタルランド", "レジャー", "東京ディズニーリゾートを運営。圧倒的なブランド力と高い収益性を誇ります。"),
    "4689": ("LINEヤフー", "IT・メディア", "LINE・Yahoo!・PayPayを擁する日本最大級のインターネット企業です。"),
    "4704": ("トレンドマイクロ", "セキュリティ", "世界展開するサイバーセキュリティ大手。法人向けクラウド保護に強みです。"),
    "4751": ("サイバーエージェント", "IT・メディア", "ネット広告・ゲーム・ABEMAを柱とするネット総合企業です。"),
    "4755": ("楽天グループ", "IT・通信", "楽天市場・楽天カード・楽天銀行・モバイルの経済圏を展開しています。"),
    "4901": ("富士フイルムHD", "ヘルスケア・精密", "医療機器・バイオCDMO・半導体材料・チェキへと見事に業態転換した優良企業です。"),
    "4902": ("コニカミノルタ", "精密機器", "オフィス複合機や産業用光学機器を展開しています。"),
    "4911": ("資生堂", "化粧品", "国内化粧品最大手。高価格帯スキンケアブランドを世界展開しています。"),
    "5019": ("出光興産", "エネルギー", "国内石油元売り2位。全固体電池材料など次世代エネルギーも育成中です。"),
    "5020": ("ENEOS HD", "エネルギー", "国内石油元売り最大手。金属・再生エネ事業と高配当が注目されます。"),
    "5101": ("横浜ゴム", "タイヤ", "乗用車向けに加え農業・建設機械向けオフハイウェイタイヤに強みがあります。"),
    "5108": ("ブリヂストン", "タイヤ", "世界トップ級のタイヤメーカー。高付加価値タイヤと安定した配当が魅力です。"),
    "5201": ("AGC", "ガラス・化学", "建築・自動車用ガラスと電子部材・バイオ医薬受託を手がけています。"),
    "5214": ("日本電気硝子", "ガラス", "ディスプレイ用や半導体向け特殊ガラスの世界的大手です。"),
    "5233": ("太平洋セメント", "セメント", "国内セメント最大手。米国西海岸事業も収益柱です。"),
    "5301": ("東海カーボン", "素材", "タイヤ補強材や電炉用黒鉛電極の世界大手です。"),
    "5332": ("TOTO", "住宅設備", "ウォシュレットなど衛生陶器で国内首位。半導体向けファインセラミックスも展開。"),
    "5333": ("日本ガイシ", "セラミックス", "自動車排ガス浄化セラミックスや半導体製造装置用部品で世界トップクラスです。"),
    "5406": ("神戸製鋼所", "鉄鋼・機械", "鉄鋼・アルミ・建設機械・電力の複合経営を展開しています。"),
    "5411": ("JFE HD", "鉄鋼", "国内2位の鉄鋼メーカー。エンジニアリング・商社事業も展開しています。"),
    "5631": ("日本製鋼所", "機械", "樹脂加工機械や防衛関連装備、大型鋳鍛鋼品に強みを持つ老舗メーカーです。"),
    "5706": ("三井金属鉱業", "非鉄金属", "AIサーバー向け極薄銅箔など機能材料で高い世界シェアを持ちます。"),
    "5711": ("三菱マテリアル", "非鉄金属", "銅製錬・超硬工具・半導体関連材料を展開しています。"),
    "5713": ("住友金属鉱山", "非鉄金属", "海外銅山・金鉱山権益とEV向け電池正極材を柱とする資源大手です。"),
    "5714": ("DOWA HD", "非鉄金属・環境", "都市鉱山リサイクル・環境処理と電子材料が強みです。"),
    "5801": ("古河電気工業", "電線・光ファイバ", "データセンター向け光ファイバや自動車ワイヤーハーネスを展開しています。"),
    "5802": ("住友電気工業", "電線・自動車部品", "自動車ワイヤーハーネス世界首位。送電ケーブルや光通信にも強みです。"),
    "5803": ("フジクラ", "電線・光ファイバ", "AIデータセンター向け高密度光ファイバケーブルで急成長中の電線大手です。"),
    "5831": ("しずおかFG", "銀行業", "静岡県を地盤とする国内トップ級の優良地方銀行グループです。"),
    "6098": ("リクルートHD", "IT・人材", "世界最大の求人検索「Indeed」と国内ホットペッパー等を展開する優良成長企業です。"),
    "6103": ("オークマ", "工作機械", "NC旋盤やマシニングセンタで世界トップ級の工作機械メーカーです。"),
    "6113": ("アマダ", "工作機械", "板金加工機械で世界首位級。手厚い配当と好財務が特長です。"),
    "6146": ("ディスコ", "半導体装置", "半導体ウエハーを切る・削る・磨く装置で世界圧倒的シェアを誇る超優良企業です。"),
    "6178": ("日本郵政", "金融・郵便", "郵便・ゆうちょ銀行・かんぽ生命を抱える巨大グループです。"),
    "6273": ("SMC", "機械・FA", "工場の自動化に不可欠な空気圧制御機器で世界シェアトップの超優良企業です。"),
    "6301": ("小松製作所", "建設機械", "建設・鉱山機械で世界2位。自動化技術と高配当が魅力です。"),
    "6302": ("住友重機械工業", "機械", "減速機・プラスチック射出成形機・建機などを展開する総合重機メーカーです。"),
    "6305": ("日立建機", "建設機械", "油圧ショベルや鉱山向け大型ダンプに強みを持つ建機大手です。"),
    "6326": ("クボタ", "農業機械", "北米・アジアの小型トラクタなど農業機械と水インフラの世界大手です。"),
    "6361": ("荏原製作所", "機械・半導体", "産業用ポンプ国内首位に加え、半導体向けCMP装置が成長柱です。"),
    "6367": ("ダイキン工業", "空調・機械", "業務用・家庭用エアコンで世界首位のグローバル優良企業です。"),
    "6471": ("日本精工", "機械部品", "ベアリング（軸受）国内首位・世界トップ級です。"),
    "6472": ("NTN", "機械部品", "自動車向け等速ジョイントや産業用ベアリングを手がけています。"),
    "6473": ("ジェイテクト", "自動車部品", "トヨタ系のステアリング・軸受メーカー大手です。"),
    "6479": ("ミネベアミツミ", "電子部品", "極小ボールベアリングで世界圧倒的シェア。半導体・モーターも展開します。"),
    "6501": ("日立製作所", "総合電機・DX", "デジタル事業「Lumada」と送配電・鉄道インフラで世界的成長を遂げる総合電機首位です。"),
    "6503": ("三菱電機", "総合電機", "FA機器・パワー半導体・空調・防衛宇宙を幅広く展開しています。"),
    "6504": ("富士電機", "電機", "パワー半導体やデータセンター向け電源設備・自販機に強みがあります。"),
    "6506": ("安川電機", "ロボット・FA", "産業用ロボットとサーボモーターで世界トップクラスのFA大手です。"),
    "6526": ("ソシオネクスト", "半導体", "顧客専用のカスタム半導体（SoC）設計に特化したファブレス半導体企業です。"),
    "6594": ("ニデック", "モーター・電機", "精密小型モーター世界首位。EV用駆動モーターやデータセンター冷却も展開します。"),
    "6645": ("オムロン", "FA・ヘルスケア", "工場自動化センサーと家庭用血圧計世界首位を両輪としています。"),
    "6674": ("GSユアサ", "電池", "自動車用鉛電池やハイブリッド・EV向けリチウムイオン電池を手がけます。"),
    "6701": ("NEC", "IT・電機", "官公庁・企業向けDX、5G通信インフラ、防衛・生体認証に強みがあります。"),
    "6702": ("富士通", "IT・電機", "国内ITサービス首位。企業向けDXクラウド「Uvance」を伸ばしています。"),
    "6723": ("ルネサスエレクトロニクス", "半導体", "自動車・産業向けマイコンで世界トップクラスの半導体メーカーです。"),
    "6724": ("セイコーエプソン", "精密機器", "大容量インクタンク式プリンタやプロジェクタで世界展開しています。"),
    "6752": ("パナソニックHD", "電機", "住宅設備・車載電池・サプライチェーンソフトを展開する総合電機大手です。"),
    "6753": ("シャープ", "電機", "白物家電や液晶ディスプレイなどを手がける電機メーカーです。"),
    "6762": ("TDK", "電子部品", "スマホ向け小型電池と磁気センサーで世界トップクラスの電子部品大手です。"),
    "6770": ("アルプスアルパイン", "電子部品", "車載用スイッチ・センサーや車載情報機器を展開しています。"),
    "6841": ("横河電機", "計測・制御", "石油・化学プラントなどの生産制御システムで世界大手です。"),
    "6857": ("アドバンテスト", "半導体装置", "AI半導体向けテスタ（検査装置）で世界トップ級のシェアを誇ります。"),
    "6861": ("キーエンス", "FA・センサー", "営業利益率50%超を誇る工場自動化センサーの世界的超高収益企業です。"),
    "6902": ("デンソー", "自動車部品", "世界トップ級の自動車部品メーカー。電動化・自動運転領域を牽引します。"),
    "6920": ("レーザーテック", "半導体装置", "最先端EUV半導体マスク欠陥検査装置で世界独占的シェアを持ちます。"),
    "6952": ("カシオ計算機", "精密機器", "G-SHOCKなど時計と関数電卓・電子辞書を展開しています。"),
    "6954": ("ファナック", "ロボット・FA", "工場の工作機械用NC装置と産業用ロボットで世界トップ級。無借金経営です。"),
    "6963": ("ローム", "半導体", "EV向けSiCパワー半導体やアナログ半導体を手がけるメーカーです。"),
    "6971": ("京セラ", "電子部品", "セラミック部品・半導体パッケージ・通信機器などを展開する好財務企業です。"),
    "6976": ("太陽誘電", "電子部品", "スマホ・車載向けの積層セラミックコンデンサ（MLCC）大手です。"),
    "6981": ("村田製作所", "電子部品", "MLCC世界首位。スマホやEVに欠かせない電子部品のトップ企業です。"),
    "6988": ("日東電工", "素材・電子部材", "光学フィルムや医療用テープなど世界ニッチトップ製品を多数持ちます。"),
    "7004": ("カナデビア", "環境・機械", "ごみ焼却発電プラントで世界トップ級（旧・日立造船）です。"),
    "7011": ("三菱重工業", "重工・防衛", "ガスタービン・原子力・防衛宇宙を手がける国内最大の総合重機メーカーです。"),
    "7012": ("川崎重工業", "重工・バイク", "航空機部品・防衛・ロボット・二輪車を幅広く展開しています。"),
    "7013": ("IHI", "重工・航空", "民間航空機エンジン部品や防衛・宇宙事業に強みを持つ重工大手です。"),
    "7186": ("コンコルディアFG", "銀行業", "横浜銀行・東日本銀行を傘下に持つ首都圏最大の地銀グループです。"),
    "7201": ("日産自動車", "自動車", "国内大手自動車メーカー。EVや北米・アジア市場での再建を進めています。"),
    "7202": ("いすゞ自動車", "自動車", "小型・中型トラックや東南アジアのピックアップトラックに強みがあります。"),
    "7205": ("日野自動車", "自動車", "トヨタ系の商用トラック・バスメーカーです。"),
    "7211": ("三菱自動車工業", "自動車", "東南アジアとプラグインハイブリッドSUVに強みを持つ自動車メーカーです。"),
    "7261": ("マツダ", "自動車", "デザイン性と北米SUV市場に強みを持つ自動車メーカーです。"),
    "7267": ("ホンダ", "自動車・二輪", "二輪車世界首位・四輪大手。安定した現金創出力と株主還元が魅力です。"),
    "7269": ("スズキ", "自動車", "軽自動車国内トップ級、さらに成長市場インドで圧倒的シェアを誇ります。"),
    "7270": ("SUBARU", "自動車", "北米市場で熱狂的ファンを持つSUV・安全運転支援「アイサイト」が強みです。"),
    "7272": ("ヤマハ発動機", "二輪・マリン", "二輪車と船外機などのマリン事業が収益柱。高配当銘柄としても人気です。"),
    "7453": ("良品計画", "小売", "「無印良品」を国内外で展開。生活雑貨・食品の強化で業績を伸ばしています。"),
    "7731": ("ニコン", "精密機器", "カメラに加え半導体露光装置や産業用測定機を展開しています。"),
    "7733": ("オリンパス", "医療機器", "消化器内視鏡で世界シェア約7割を握るグローバル医療機器企業です。"),
    "7735": ("SCREEN HD", "半導体装置", "半導体ウエハー洗浄装置で世界トップシェアを持つ装置大手です。"),
    "7741": ("HOYA", "精密・医療", "半導体用マスクブランクスとメガネレンズ・コンタクトを展開する高収益企業です。"),
    "7751": ("キヤノン", "精密機器", "カメラ・複合機に加え、医療機器や半導体装置を育成。高配当も魅力です。"),
    "7752": ("リコー", "精密機器", "オフィス複合機からデジタルサービス企業への転換を進めています。"),
    "7762": ("シチズン時計", "精密機器", "時計に加え小型精密工作機械も収益柱。配当還元に積極的です。"),
    "7832": ("バンダイナムコHD", "エンタメ", "ガンダム・ドラゴンボール・ワンピースなど強力IPを多角展開するエンタメ大手です。"),
    "7911": ("TOPPAN HD", "印刷・電子部材", "印刷から半導体フォトマスク・パッケージ・DX事業へ構造転換中です。"),
    "7912": ("大日本印刷", "印刷・電子部材", "半導体部材・電池包材・デジタル事業を展開。自社株買いなど還元も活発です。"),
    "7951": ("ヤマハ", "楽器", "ピアノなど総合楽器で世界首位。音響機器も展開しています。"),
    "8001": ("伊藤忠商事", "総合商社", "ファミリーマートなど非資源分野に圧倒的強みを持つトップ総合商社です。"),
    "8002": ("丸紅", "総合商社", "穀物・電力・航空機リースなど非資源と資源のバランスが良い総合商社です。"),
    "8015": ("豊田通商", "商社", "トヨタグループの中核商社。アフリカ事業や再エネ・自動車サプライチェーンに強み。"),
    "8031": ("三井物産", "総合商社", "鉄鉱石・LNGなど優良資源権益とヘルスケアを展開する総合商社大手です。"),
    "8035": ("東京エレクトロン", "半導体装置", "半導体製造装置で国内首位・世界トップ級の超優良成長企業です。"),
    "8053": ("住友商事", "総合商社", "メディア・不動産・鋼管など幅広い事業を持つ総合商社。高配当も魅力です。"),
    "8233": ("高島屋", "百貨店", "日本橋・新宿など有力百貨店と商業施設開発（東神開発）を展開しています。"),
    "8252": ("丸井グループ", "小売・金融", "エポスカードなどフィンテック事業が収益柱。株主還元にも熱心です。"),
    "8253": ("クレディセゾン", "金融", "クレジットカード大手。不動産金融や海外事業も伸ばしています。"),
    "8267": ("イオン", "小売", "国内最大の総合スーパー・ショッピングモール・金融グループです。"),
    "8304": ("あおぞら銀行", "銀行業", "法人金融・投資銀行業務に特色を持つ銀行です。"),
    "8308": ("りそなHD", "銀行業", "首都圏・関西圏の中小企業・個人向けに強い国内最大級のリテール銀行です。"),
    "8309": ("三井住友トラストG", "銀行業", "国内最大の信託銀行グループ。資産運用・不動産仲介に強みがあります。"),
    "8316": ("三井住友FG", "銀行業", "高収益体質のメガバンク。Oliveなど個人向けデジタル金融も好調です。"),
    "8331": ("千葉銀行", "銀行業", "千葉県を地盤とする国内トップ級の優良地方銀行です。"),
    "8354": ("ふくおかFG", "銀行業", "福岡銀行・熊本銀行などを擁する九州最大の地銀グループです。"),
    "8411": ("みずほFG", "銀行業", "国内3大メガバンクの一角。大企業取引と米州投資銀行業務に強みです。"),
    "8591": ("オリックス", "金融・リース", "リース・不動産・空港運営・再エネなど多角経営で安定利益を出す人気株です。"),
    "8601": ("大和証券グループ本社", "証券・金融", "国内2位の総合証券。資産管理型モデルと高配当性向が特長です。"),
    "8604": ("野村HD", "証券・金融", "国内最大の総合証券グループ。富裕層向け資産管理と投資銀行を展開します。"),
    "8630": ("SOMPO HD", "保険", "国内3大損保の一角。海外保険と国内介護事業も展開しています。"),
    "8697": ("日本取引所グループ", "金融インフラ", "東京証券取引所を運営。圧倒的な独占基盤と高い利益率を誇ります。"),
    "8725": ("MS&ADインシュアランスG", "保険", "三井住友海上・あいおいニッセイ同和を傘下に持つ損保大手です。"),
    "8750": ("第一生命HD", "保険", "国内生命保険大手。海外生保展開と積極的な株主還元が特長です。"),
    "8766": ("東京海上HD", "保険", "国内損保トップ。欧米の優良保険会社を買収し世界中で安定収益を稼ぎます。"),
    "8795": ("T&D HD", "保険", "太陽生命・大同生命を傘下に持つ生保グループです。"),
    "8801": ("三井不動産", "不動産", "オフィス・ららぽーと・マンションを展開する国内最大の総合不動産大手です。"),
    "8802": ("三菱地所", "不動産", "東京・丸の内のオフィスビル群という圧倒的な資産を持つ総合不動産大手です。"),
    "8804": ("東京建物", "不動産", "東京駅八重洲再開発などを手がける老舗総合不動産会社です。"),
    "8830": ("住友不動産", "不動産", "東京都心の大型オフィスビル賃貸と高級マンション分譲に強みがあります。"),
    "9001": ("東武鉄道", "鉄道", "関東最大の路線網と東京スカイツリー・沿線不動産を展開しています。"),
    "9005": ("東急", "鉄道", "渋谷・東横線・田園都市線の優良沿線に鉄道・不動産・ホテルを展開します。"),
    "9007": ("小田急電鉄", "鉄道", "新宿〜小田原・箱根を結ぶ鉄道と沿線不動産・観光事業を展開しています。"),
    "9008": ("京王電鉄", "鉄道", "新宿〜八王子・高尾を結ぶ鉄道とホテル・百貨店を運営しています。"),
    "9009": ("京成電鉄", "鉄道", "成田空港アクセス路線とオリエンタルランド株の保有が特徴です。"),
    "9020": ("JR東日本", "鉄道", "首都圏・東日本の鉄道網と駅ビル・Suica経済圏を運営しています。"),
    "9021": ("JR西日本", "鉄道", "関西・山陽新幹線と大阪駅再開発などの不動産・流通を展開します。"),
    "9022": ("JR東海", "鉄道", "日本の大動脈・東海道新幹線という極めて収益性の高い基盤を持ちます。"),
    "9064": ("ヤマトHD", "物流", "宅急便国内最大手。法人向け物流ソリューションの拡大を進めています。"),
    "9101": ("日本郵船", "海運", "国内海運最大手。自動車船・LNG船・航空貨物・コンテナ船を展開します。"),
    "9104": ("商船三井", "海運", "国内海運2位。LNG船や不動産・フェリーなど安定収益源を強化中です。"),
    "9107": ("川崎汽船", "海運", "自動車専用船やコンテナ船合弁事業を展開する海運大手です。"),
    "9147": ("NIPPON EXPRESS HD", "物流", "国内最大の総合物流企業。海外フォワーディング網を拡大中です。"),
    "9201": ("日本航空", "航空", "国内2大航空会社の一角。国際線回復とマイル・非航空事業を強化中です。"),
    "9202": ("ANA HD", "航空", "国内最大の航空グループ。国際線・LCCピーチ・貨物事業を展開しています。"),
    "9301": ("三菱倉庫", "倉庫・不動産", "医薬品物流に強みを持つ倉庫首位。都心オフィス賃貸も安定収益源です。"),
    "9434": ("ソフトバンク", "通信", "携帯通信・PayPay・LINEヤフーを傘下に持つ高配当通信大手です。"),
    "9501": ("東京電力HD", "電力", "関東圏を供給エリアとする電力最大手です。"),
    "9502": ("中部電力", "電力", "中部圏の電力大手。JERAでの発電事業も手がけています。"),
    "9503": ("関西電力", "電力", "関西圏の電力大手。原発再稼働により安定した収益力を回復しています。"),
    "9531": ("東京ガス", "ガス", "首都圏地盤の都市ガス最大手。北米シェールガスや不動産も展開します。"),
    "9532": ("大阪ガス", "ガス", "関西圏地盤の都市ガス大手。海外エネルギーや情報事業も展開しています。"),
    "9602": ("東宝", "エンタメ", "映画配給国内圧倒的首位。アニメ映画と都心不動産賃貸の安定収益が強みです。"),
    "9735": ("セコム", "警備・サービス", "国内警備サービス圧倒的首位。防災・医療・データセンターも展開する好財務企業です。"),
    "9766": ("コナミグループ", "ゲーム", "eFootball・パワプロ・遊戯王などの人気IPとスポーツクラブを展開しています。"),
    "9843": ("ニトリHD", "小売", "家具・インテリア国内首位。30期超の連続増収増益を築いた優良小売企業です。"),
    "9983": ("ファーストリテイリング", "アパレル", "ユニクロ・GUを世界展開するグローバルアパレル大手です。"),
    "9984": ("ソフトバンクグループ", "投資・AI", "英Arm社をはじめ世界のAI・テクノロジー企業へ投資する投資会社です。"),
}

FINANCIAL_SECTORS = {
    "銀行業",
    "保険",
    "証券・金融",
    "金融・保証",
    "金融・郵便",
    "金融",
    "金融・リース",
    "金融インフラ",
}

SECTOR_EN_TO_JA = {
    "Technology": "IT・ハイテク",
    "Financial Services": "金融",
    "Consumer Cyclical": "消費・サービス",
    "Consumer Defensive": "食品・日用品",
    "Industrials": "機械・インフラ",
    "Healthcare": "医療・医薬",
    "Communication Services": "通信・メディア",
    "Basic Materials": "化学・素材",
    "Energy": "エネルギー",
    "Real Estate": "不動産",
    "Utilities": "電力・ガス",
}


# =============================================================================
# 2. 数値計算・テクニカル指標・安全サニタイズ用ヘルパー関数
# =============================================================================
def safe_float(val: Any) -> Optional[float]:
    """NaNやInfを安全にNoneへ変換する"""
    if val is None:
        return None
    try:
        f = float(val)
        if math.isnan(f) or math.isinf(f):
            return None
        return f
    except (TypeError, ValueError):
        return None


def sanitize_for_json(obj: Any) -> Any:
    """JSON出力前にNaN/InfをすべてNoneへ変換してパースエラーを防止する"""
    if isinstance(obj, dict):
        return {k: sanitize_for_json(v) for k, v in obj.items()}
    if isinstance(obj, list):
        return [sanitize_for_json(v) for v in obj]
    if isinstance(obj, (np.integer,)):
        return int(obj)
    if isinstance(obj, (float, np.floating)):
        f = float(obj)
        return None if (math.isnan(f) or math.isinf(f)) else f
    if isinstance(obj, (np.bool_,)):
        return bool(obj)
    return obj


def compute_rsi_series(close_series: pd.Series, period: int = 14) -> pd.Series:
    """Wilder法ベースの14日RSIを計算（全上昇時の100・無変動時の50を正確に処理）"""
    delta = close_series.diff()
    gain = delta.clip(lower=0.0)
    loss = -delta.clip(upper=0.0)
    avg_gain = gain.ewm(alpha=1.0 / period, min_periods=period, adjust=False).mean()
    avg_loss = loss.ewm(alpha=1.0 / period, min_periods=period, adjust=False).mean()

    with np.errstate(divide="ignore", invalid="ignore"):
        rs = avg_gain / avg_loss
        rsi_vals = np.where(
            avg_loss == 0,
            np.where(avg_gain > 0, 100.0, 50.0),
            100.0 - (100.0 / (1.0 + rs)),
        )
    rsi = pd.Series(rsi_vals, index=close_series.index)
    return rsi.fillna(50.0).clip(0.0, 100.0)


def find_df_row(df: Optional[pd.DataFrame], candidates: List[str]) -> Optional[pd.Series]:
    """財務諸表DataFrameから複数候補名に一致する行を返す"""
    if df is None or not isinstance(df, pd.DataFrame) or df.empty:
        return None
    idx_map = {str(k).strip().lower(): k for k in df.index}
    for name in candidates:
        key = name.strip().lower()
        if key in idx_map:
            return df.loc[idx_map[key]]
    return None


def sorted_fiscal_columns(row: pd.Series, max_periods: int) -> List[Any]:
    """財務諸表の列を日付順に並べ、直近max_periods期分を古い→新しい順で返す"""
    cols = list(row.index)
    try:
        cols_sorted = sorted(cols, key=lambda c: pd.Timestamp(c))
    except Exception:
        # 日付変換できない場合はyfinance標準（新→旧）を逆順にする
        cols_sorted = list(reversed(cols))
    return cols_sorted[-max_periods:]


def get_latest_value(row: Optional[pd.Series]) -> Optional[float]:
    """財務諸表の1行から最新の有効数値を取得"""
    if row is None:
        return None
    cols = sorted_fiscal_columns(row, max_periods=len(row.index))
    for col in reversed(cols):
        f = safe_float(row[col])
        if f is not None:
            return f
    return None


def classify_signal_and_reason(
    price: float,
    ma200: float,
    ma200_diff_pct: float,
    rsi: float,
    dividend_yield: float,
    market_cap_oku: Optional[float],
    sales_growth_pct: Optional[float],
    sales_growth_3y10: bool,
) -> Tuple[str, str]:
    """200日移動平均線とRSIから初心者向けシグナルと1行のやさしい日本語理由を生成する"""
    mcap_note = (
        f"時価総額{int(round(market_cap_oku))}億円の小型株が、"
        if (market_cap_oku is not None and 0 < market_cap_oku <= 300)
        else ""
    )

    # 1. 200日線割れ → いまは見送り（下降トレンド警戒）
    if ma200_diff_pct < 0:
        return (
            "danger",
            f"株価が過去1年の平均（200日線：{int(round(ma200)):,}円）より {ma200_diff_pct:.1f}% 下回って下落中。200日線を超えて上がり調子に戻るまで見送りが安全です。",
        )

    # 2. RSI 70以上 → 高値づかみ注意
    if rsi >= 70:
        return (
            "overheated",
            f"人気が集中して温度計（RSI）が {int(round(rsi))} の過熱ゾーンに入っています。今は高値づかみになりやすいため、少し冷めて下がるのを待ちましょう。",
        )

    # 3. 200日線より上 かつ RSI 30以下 → バーゲン価格（売られすぎ）
    if rsi <= 30:
        return (
            "oversold",
            f"{mcap_note}長い目では上がり調子なのに、直近で売られすぎて温度計（RSI）が {int(round(rsi))} のバーゲン圏に！200日線のすぐ上（+{ma200_diff_pct:.1f}%）で反発を狙いたい水準です。",
        )

    # 4. 200日線より上で乖離0〜5%以内、またはRSI 35以下 → 今が買いどき（押し目チャンス）
    if ma200_diff_pct <= 5.0 or rsi <= 35:
        extra = ""
        if sales_growth_3y10:
            extra = "連続高成長の注目株が、"
        elif dividend_yield >= 3.5:
            extra = f"配当利回り{dividend_yield:.1f}%の高配当株が、"
        return (
            "buy_dip",
            f"{mcap_note}{extra}長い目で見ると上がり調子なのに、いま200日線まであと +{ma200_diff_pct:.1f}% の一時的な値下げゾーン！反発を狙いやすい好タイミングです。",
        )

    # 5. それ以外（200日線より+5%超上＆RSI 36〜69） → もう少し待とう（押し目待ち）
    wait_price = int(round(ma200 * 1.02))
    return (
        "wait",
        f"{mcap_note}上がり調子で好調ですが、今は200日線より +{ma200_diff_pct:.1f}% ほど高め。焦らず {wait_price:,}円前後まで一休みして下がるのを待ち伏せしたい状態です。",
    )


def detect_bounce_indices(candles_df: pd.DataFrame) -> List[int]:
    """直近60営業日の中で、200日線付近（-1.5%〜+2.5%）にタッチして反発した日のインデックスを最大3個検出"""
    bounces: List[int] = []
    n = len(candles_df)
    if n < 10:
        return bounces

    lows = candles_df["Low"].values
    closes = candles_df["Close"].values
    ma200s = candles_df["MA200"].values

    for i in range(4, n - 4):
        m = safe_float(ma200s[i])
        low_i = safe_float(lows[i])
        close_i = safe_float(closes[i])
        if m is None or m <= 0 or low_i is None or close_i is None:
            continue
        dist = (low_i - m) / m
        if -0.015 <= dist <= 0.025 and close_i >= m * 0.99:
            future_vals = [safe_float(x) for x in closes[i + 1 : min(n, i + 5)]]
            future_vals = [x for x in future_vals if x is not None]
            if future_vals and max(future_vals) >= close_i * 1.02:
                if not bounces or (i - bounces[-1] >= 10):
                    bounces.append(i)
    return bounces[-3:]


def calc_recommended_score(
    signal: str,
    equity_ratio: Optional[float],
    is_financial: bool,
    roe: Optional[float],
    psr: Optional[float],
    dividend_yield: float,
    net_cash_ratio: Optional[float],
    sales_growth_3y10: bool,
    ocf_positive: bool,
    market_cap_oku: Optional[float],
) -> int:
    """「今のおすすめ順」のための総合スコア（10〜99）"""
    score = 50.0
    if signal == "buy_dip":
        score += 20
    elif signal == "oversold":
        score += 18
    elif signal == "wait":
        score += 6
    elif signal == "overheated":
        score -= 8
    elif signal == "danger":
        score -= 22

    if ocf_positive:
        score += 8
    if is_financial or (equity_ratio is not None and equity_ratio >= 50):
        score += 7
    elif equity_ratio is not None and equity_ratio >= 40:
        score += 4

    if roe is not None:
        if roe >= 15:
            score += 8
        elif roe >= 10:
            score += 6
        elif roe >= 8:
            score += 3

    if psr is not None:
        if psr < 1.0:
            score += 7
        elif psr < 2.0:
            score += 3

    if dividend_yield >= 3.0:
        score += 5
    if net_cash_ratio is not None and net_cash_ratio >= 50:
        score += 5
    if sales_growth_3y10:
        score += 7
    if market_cap_oku is not None and 0 < market_cap_oku <= 300:
        score += 3

    return int(max(10, min(99, round(score))))


# =============================================================================
# 3. バッチ株価取得（yfinance 0.2.50+ のMultiIndex仕様変化にも完全対応）
# =============================================================================
def normalize_ohlcv_df(sub: pd.DataFrame) -> Optional[pd.DataFrame]:
    """1銘柄分のOHLCV DataFrameをフラットな列構造（Open/High/Low/Close/Volume）に正規化"""
    if sub is None or sub.empty:
        return None
    df = sub.copy()
    if isinstance(df.columns, pd.MultiIndex):
        # まれにMultiIndexが残っている場合はOHLCV名があるレベルを採用
        ohlcv_names = {"Open", "High", "Low", "Close", "Volume"}
        if set(df.columns.get_level_values(0)) & ohlcv_names:
            df.columns = df.columns.get_level_values(0)
        else:
            df.columns = df.columns.get_level_values(-1)
    # 重複カラムがある場合は先頭のみ残す
    df = df.loc[:, ~df.columns.duplicated()]
    required = {"Open", "High", "Low", "Close", "Volume"}
    if not required.issubset(set(df.columns)):
        return None
    df = df[["Open", "High", "Low", "Close", "Volume"]].dropna(subset=["Close"])
    return df if not df.empty else None


def download_price_history_batches(codes: List[str], chunk_size: int = 50) -> Dict[str, pd.DataFrame]:
    """yfinanceで18ヶ月分の日足データを50社ずつまとめて高速ダウンロード"""
    price_map: Dict[str, pd.DataFrame] = {}
    total = len(codes)

    for start in range(0, total, chunk_size):
        chunk = codes[start : start + chunk_size]
        tickers_str = " ".join([f"{c}.T" for c in chunk])
        print(f"📈 株価データ取得中... ({start + 1}〜{min(start + chunk_size, total)} / {total}社)")
        try:
            df = yf.download(
                tickers=tickers_str,
                period="18mo",
                interval="1d",
                group_by="ticker",
                auto_adjust=True,
                threads=True,
                progress=False,
            )
            if df is None or df.empty:
                continue

            if isinstance(df.columns, pd.MultiIndex):
                lvl0 = set(df.columns.get_level_values(0))
                lvl1 = set(df.columns.get_level_values(1))
                for c in chunk:
                    sym = f"{c}.T"
                    sub = None
                    if sym in lvl0:
                        sub = df[sym]
                    elif sym in lvl1:
                        sub = df.xs(sym, axis=1, level=1)
                    norm = normalize_ohlcv_df(sub) if sub is not None else None
                    if norm is not None:
                        price_map[c] = norm
            elif len(chunk) == 1:
                norm = normalize_ohlcv_df(df)
                if norm is not None:
                    price_map[chunk[0]] = norm
        except Exception as e:
            print(f"  ⚠️ バッチ取得で一部エラー: {e}")

        time.sleep(0.5)

    return price_map


def extract_stock_record(code: str, hist_df: pd.DataFrame) -> Optional[Dict[str, Any]]:
    """1銘柄分のテクニカル＋ファンダメンタルズデータを構築"""
    if hist_df is None or len(hist_df) < 60:
        return None

    df = hist_df.copy()
    # 200営業日移動平均線（上場間もない銘柄でも60日以上あれば算出）
    df["MA200"] = df["Close"].rolling(window=200, min_periods=min(len(df), 60)).mean()
    df["RSI14"] = compute_rsi_series(df["Close"], 14)

    latest = df.iloc[-1]
    prev = df.iloc[-2] if len(df) >= 2 else latest

    price = safe_float(latest["Close"])
    prev_close = safe_float(prev["Close"])
    ma200 = safe_float(latest["MA200"])
    rsi = safe_float(latest["RSI14"])
    volume = safe_float(latest["Volume"]) or 0.0

    if price is None or price <= 0 or ma200 is None or ma200 <= 0:
        return None

    change_pct = ((price - prev_close) / prev_close * 100.0) if (prev_close and prev_close > 0) else 0.0
    ma200_diff_pct = (price - ma200) / ma200 * 100.0
    rsi = rsi if rsi is not None else 50.0

    avg_vol_20 = safe_float(df["Volume"].tail(20).mean())
    vol_ratio = (volume / avg_vol_20) if (avg_vol_20 and avg_vol_20 > 0) else 1.0

    # 直近60営業日のローソク足配列（[日付, 始, 高, 安, 終, 200日線, 出来高, RSI]）
    recent60 = df.tail(60).reset_index()
    candles: List[List[Any]] = []
    for _, row in recent60.iterrows():
        dt = row["Date"] if "Date" in row else row.iloc[0]
        dt_str = f"{dt.month}/{dt.day}" if hasattr(dt, "month") else str(dt)[5:10]
        o_v = safe_float(row["Open"]) or price
        h_v = safe_float(row["High"]) or price
        l_v = safe_float(row["Low"]) or price
        c_v = safe_float(row["Close"]) or price
        m_v = safe_float(row["MA200"]) or ma200
        v_v = int(safe_float(row["Volume"]) or 0)
        r_v = int(round(safe_float(row["RSI14"]) or rsi))
        candles.append([
            dt_str,
            round(o_v, 1),
            round(h_v, 1),
            round(l_v, 1),
            round(c_v, 1),
            round(m_v, 1),
            v_v,
            r_v,
        ])
    bounce_indices = detect_bounce_indices(recent60)

    # ファンダメンタルズ取得（yfinance Ticker）
    t = yf.Ticker(f"{code}.T")
    info: Dict[str, Any] = {}
    income_stmt = pd.DataFrame()
    balance_sheet = pd.DataFrame()
    cashflow = pd.DataFrame()

    try:
        info = t.info or {}
    except Exception:
        info = {}

    try:
        income_stmt = t.income_stmt
    except Exception:
        income_stmt = pd.DataFrame()

    try:
        balance_sheet = t.balance_sheet
    except Exception:
        balance_sheet = pd.DataFrame()

    try:
        cashflow = t.cashflow
    except Exception:
        cashflow = pd.DataFrame()

    # マスタ情報（日本語社名・業種・事業紹介）
    master = JP_STOCK_MASTER.get(code)
    if master:
        name, sector, business = master
    else:
        name = str(info.get("shortName") or info.get("longName") or f"銘柄 {code}")
        en_sec = str(info.get("sector") or "")
        sector = SECTOR_EN_TO_JA.get(en_sec, "その他")
        business = f"{sector}分野の上場企業です。詳しい事業内容は下の外部リンクから確認できます。"

    is_financial = sector in FINANCIAL_SECTORS

    # 時価総額（億円）：取れない場合は発行済株式数×株価で補完
    market_cap = safe_float(info.get("marketCap"))
    if market_cap is None or market_cap <= 0:
        shares = safe_float(info.get("sharesOutstanding"))
        if shares and shares > 0:
            market_cap = shares * price
    market_cap_oku = round(market_cap / 1e8, 1) if (market_cap and market_cap > 0) else None

    # 貸借対照表から自己資本比率・流動比率・ネットキャッシュ比率を算出
    equity_row = find_df_row(
        balance_sheet,
        ["Stockholders Equity", "Common Stock Equity", "Total Equity Gross Minority Interest"],
    )
    assets_row = find_df_row(balance_sheet, ["Total Assets"])
    curr_assets_row = find_df_row(balance_sheet, ["Current Assets", "Total Current Assets"])
    curr_liab_row = find_df_row(balance_sheet, ["Current Liabilities", "Total Current Liabilities"])
    cash_row = find_df_row(
        balance_sheet,
        ["Cash Cash Equivalents And Short Term Investments", "Cash And Cash Equivalents"],
    )
    debt_row = find_df_row(balance_sheet, ["Total Debt"])

    equity = get_latest_value(equity_row)
    assets = get_latest_value(assets_row)
    curr_assets = get_latest_value(curr_assets_row)
    curr_liab = get_latest_value(curr_liab_row)
    cash_val = get_latest_value(cash_row)
    if cash_val is None:
        cash_val = safe_float(info.get("totalCash"))
    debt_val = get_latest_value(debt_row)
    if debt_val is None:
        debt_val = safe_float(info.get("totalDebt")) or 0.0

    equity_ratio = (
        round((equity / assets) * 100.0, 1)
        if (equity is not None and assets is not None and assets > 0)
        else None
    )

    current_ratio: Optional[float] = None
    if curr_assets is not None and curr_liab is not None and curr_liab > 0:
        current_ratio = round((curr_assets / curr_liab) * 100.0, 0)
    else:
        info_cr = safe_float(info.get("currentRatio"))
        if info_cr is not None and info_cr > 0:
            current_ratio = round(info_cr * 100.0, 0)

    net_cash_ratio: Optional[float] = None
    if cash_val is not None and market_cap is not None and market_cap > 0:
        net_cash_ratio = round(((cash_val - debt_val) / market_cap) * 100.0, 0)

    # 売上・営業利益推移（最大4期・億円・古い→新しい順）
    rev_row = find_df_row(income_stmt, ["Total Revenue", "Operating Revenue"])
    op_row = find_df_row(income_stmt, ["Operating Income", "EBIT", "Net Income"])

    years: List[str] = []
    rev_hist: List[float] = []
    op_hist: List[float] = []
    if rev_row is not None:
        for col in sorted_fiscal_columns(rev_row, max_periods=4):
            r_val = safe_float(rev_row[col])
            o_val = safe_float(op_row[col]) if (op_row is not None and col in op_row.index) else None
            if r_val is not None:
                yr_label = f"{str(col.year)[2:]}/{col.month}" if hasattr(col, "year") else str(col)[:7]
                years.append(yr_label)
                rev_hist.append(round(r_val / 1e8, 1))
                op_hist.append(round(o_val / 1e8, 1) if o_val is not None else 0.0)

    # 売上成長率 ＆ 連続10%超増収チェック
    sales_growth_pct: Optional[float] = None
    sales_growth_3y10 = False
    if len(rev_hist) >= 2 and rev_hist[-2] > 0:
        sales_growth_pct = round(((rev_hist[-1] - rev_hist[-2]) / rev_hist[-2]) * 100.0, 1)
        yoy_rates = []
        for idx in range(1, len(rev_hist)):
            if rev_hist[idx - 1] > 0:
                yoy_rates.append(((rev_hist[idx] - rev_hist[idx - 1]) / rev_hist[idx - 1]) * 100.0)
        if len(yoy_rates) >= 2 and all(r > 10.0 for r in yoy_rates[-3:]):
            sales_growth_3y10 = True
    else:
        info_rg = safe_float(info.get("revenueGrowth"))
        if info_rg is not None:
            sales_growth_pct = round(info_rg * 100.0, 1)

    # キャッシュフロー推移（最大3期・億円・古い→新しい順）
    ocf_row = find_df_row(cashflow, ["Operating Cash Flow", "Cash Flow From Continuing Operating Activities"])
    icf_row = find_df_row(cashflow, ["Investing Cash Flow", "Cash Flow From Continuing Investing Activities"])
    fcf_row = find_df_row(cashflow, ["Free Cash Flow"])

    cf_hist: List[Dict[str, Any]] = []
    if ocf_row is not None:
        for col in sorted_fiscal_columns(ocf_row, max_periods=3):
            ocf_v = safe_float(ocf_row[col])
            icf_v = safe_float(icf_row[col]) if (icf_row is not None and col in icf_row.index) else 0.0
            fcf_v = safe_float(fcf_row[col]) if (fcf_row is not None and col in fcf_row.index) else None
            if ocf_v is not None:
                icf_clean = icf_v if icf_v is not None else 0.0
                if fcf_v is None:
                    fcf_v = ocf_v + icf_clean
                yr_label = f"{str(col.year)[2:]}/{col.month}" if hasattr(col, "year") else str(col)[:7]
                cf_hist.append({
                    "year": yr_label,
                    "ocf": round(ocf_v / 1e8, 1),
                    "icf": round(icf_clean / 1e8, 1),
                    "fcf": round(fcf_v / 1e8, 1),
                })

    if cf_hist:
        ocf_positive = cf_hist[-1]["ocf"] > 0
        fcf_positive = cf_hist[-1]["fcf"] > 0
    else:
        info_ocf = safe_float(info.get("operatingCashflow"))
        info_fcf = safe_float(info.get("freeCashflow"))
        ocf_positive = info_ocf is not None and info_ocf > 0
        fcf_positive = info_fcf is not None and info_fcf > 0

    # ROE・ROA・PSR・PER
    roe_raw = safe_float(info.get("returnOnEquity"))
    roe = round(roe_raw * 100.0, 1) if roe_raw is not None else None
    if roe is None and equity is not None and equity > 0:
        ni_row = find_df_row(income_stmt, ["Net Income", "Net Income Common Stockholders"])
        ni_val = get_latest_value(ni_row)
        if ni_val is not None:
            roe = round((ni_val / equity) * 100.0, 1)

    roa_raw = safe_float(info.get("returnOnAssets"))
    roa = round(roa_raw * 100.0, 1) if roa_raw is not None else None

    psr_raw = safe_float(info.get("priceToSalesTrailing12Months"))
    if (psr_raw is None or psr_raw <= 0) and market_cap and rev_hist and rev_hist[-1] > 0:
        psr_raw = market_cap / (rev_hist[-1] * 1e8)
    psr = round(psr_raw, 2) if (psr_raw is not None and 0 < psr_raw < 500) else None

    per_raw = safe_float(info.get("forwardPE")) or safe_float(info.get("trailingPE"))
    per = round(per_raw, 1) if (per_raw is not None and 0 < per_raw < 500) else None

    # 予想配当利回り（yfinanceのバージョン差による100倍ズレを確実に防ぐ）
    dividend_yield = 0.0
    div_rate = safe_float(info.get("dividendRate"))
    trailing_dy = safe_float(info.get("trailingAnnualDividendYield"))
    raw_dy = safe_float(info.get("dividendYield"))

    if div_rate is not None and div_rate >= 0 and price > 0:
        cand = round((div_rate / price) * 100.0, 2)
        if 0.0 <= cand <= 15.0:
            dividend_yield = cand
        elif trailing_dy is not None and 0.0 <= trailing_dy <= 0.15:
            dividend_yield = round(trailing_dy * 100.0, 2)
    elif trailing_dy is not None and 0.0 <= trailing_dy <= 0.15:
        dividend_yield = round(trailing_dy * 100.0, 2)
    elif raw_dy is not None and raw_dy > 0:
        if raw_dy < 0.25:
            dividend_yield = round(raw_dy * 100.0, 2)
        elif raw_dy <= 15.0:
            dividend_yield = round(raw_dy, 2)

    # シグナル判定＆おすすめスコア
    signal, reason_line = classify_signal_and_reason(
        price,
        ma200,
        ma200_diff_pct,
        rsi,
        dividend_yield,
        market_cap_oku,
        sales_growth_pct,
        sales_growth_3y10,
    )
    recommended_score = calc_recommended_score(
        signal,
        equity_ratio,
        is_financial,
        roe,
        psr,
        dividend_yield,
        net_cash_ratio,
        sales_growth_3y10,
        ocf_positive,
        market_cap_oku,
    )

    return {
        "code": code,
        "name": name,
        "sector": sector,
        "business": business,
        "price": round(price, 1),
        "changePct": round(change_pct, 2),
        "marketCapOku": market_cap_oku,
        "ma200": round(ma200, 1),
        "ma200DiffPct": round(ma200_diff_pct, 1),
        "rsi": int(round(rsi)),
        "volume": int(round(volume)),
        "volRatio": round(vol_ratio, 2),
        "signal": signal,
        "reasonLine": reason_line,
        "equityRatio": equity_ratio,
        "isFinancial": is_financial,
        "currentRatio": current_ratio,
        "roe": roe,
        "roa": roa,
        "psr": psr,
        "per": per,
        "netCashRatio": net_cash_ratio,
        "dividendYield": dividend_yield,
        "salesGrowthPct": sales_growth_pct,
        "salesGrowth3y10": sales_growth_3y10,
        "ocfPositive": ocf_positive,
        "fcfPositive": fcf_positive,
        "recommendedScore": recommended_score,
        "years": years,
        "revenueHistory": rev_hist,
        "opProfitHistory": op_hist,
        "cfHistory": cf_hist,
        "bounceIndices": bounce_indices,
        "candles": candles,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description="日本株かんたんナビ用データ収集スクリプト")
    parser.add_argument("--limit", type=int, default=0, help="テスト用に取得社数を制限（例: --limit 20）")
    parser.add_argument("--out", type=str, default="data/stocks.json", help="出力先JSONファイルパス")
    args = parser.parse_args()

    codes = list(JP_STOCK_MASTER.keys())
    if args.limit and args.limit > 0:
        codes = codes[: args.limit]

    jst = timezone(timedelta(hours=9))
    start_ts = datetime.now(jst)
    print(f"🚀 データ収集を開始します（対象：{len(codes)}社 / 開始時刻：{start_ts.strftime('%Y/%m/%d %H:%M JST')}）")

    # 1. 株価履歴をバッチでまとめて取得
    price_map = download_price_history_batches(codes, chunk_size=50)
    print(f"✅ 株価履歴の取得完了：{len(price_map)} / {len(codes)}社")

    # 2. 各社の詳細指標（テクニカル＋財務）を計算
    results: List[Dict[str, Any]] = []
    for idx, code in enumerate(codes, 1):
        hist_df = price_map.get(code)
        if hist_df is None:
            continue
        try:
            rec = extract_stock_record(code, hist_df)
            if rec:
                results.append(rec)
        except Exception as e:
            print(f"  ⚠️ {code} の処理中にスキップ: {e}")

        if idx % 25 == 0 or idx == len(codes):
            print(f"📊 分析進捗：{idx} / {len(codes)}社（成功：{len(results)}社）")

        time.sleep(0.25)

    # 3. data/stocks.json に保存（取得件数が0件のときは既存ファイルを壊さない）
    if not results:
        raise RuntimeError("銘柄データを1社も取得できませんでした。ネットワーク状況をご確認ください。")

    out_dir = os.path.dirname(args.out)
    if out_dir:
        os.makedirs(out_dir, exist_ok=True)

    now_jst = datetime.now(jst)
    payload = sanitize_for_json({
        "updatedAt": now_jst.strftime("%Y/%m/%d %H:%M JST"),
        "count": len(results),
        "stocks": results,
    })

    with open(args.out, "w", encoding="utf-8") as f:
        json.dump(payload, f, ensure_ascii=False, separators=(",", ":"), allow_nan=False)

    elapsed = (now_jst - start_ts).total_seconds()
    print(f"🎉 完了！ {len(results)}社を {args.out} に保存しました（所要時間：{int(elapsed)}秒）")


if __name__ == "__main__":
    main()