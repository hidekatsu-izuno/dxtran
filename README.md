# dxtran

`dxt` は、YAML に定義した CSV・JSONL・Apache アクセスログ（入力専用）・固定長・行順編成（lines）・RDW・Parquet ファイルを Apache DataFusion SQL で変換する Rust 製 CLI です。設計仕様は [docs/SPEC.md](docs/SPEC.md) にあります。

```sh
cargo build --locked --release
cargo run -- check examples/basic/job.yml --scan
cargo run -- explain examples/basic/job.yml
cargo run -- run examples/basic/job.yml --threads 4 --memory-limit 512MiB
```

サンプルの結果は `examples/basic/totals.csv` に出力されます。相対パスは、その値を記述した YAML ファイルがあるディレクトリから解決します。既存出力を置き換えるには出力定義に `mode: overwrite` を指定します。

ジョブ全体、入出力・process、項目・ビット、パラメーター、チェック等に `description` で説明を記述できます。

```yaml
description: 地域別の売上を集計するジョブ
input:
  - id: sales
    description: 売上明細
    # format・path・encoding等は通常どおり指定
    fields:
      - {name: amount, type: decimal, description: 売上金額（円）}
```

`dxt doc job.yml` はimport展開後の説明・項目一覧・SQL・チェック・設定をMarkdownで標準出力します。見出し・表・定型文は英語で、`description`・SQL・メッセージ等の設定値は原文を保持します。データファイルや必須パラメーターの実値がなくても生成でき、SQLやLuaは実行しません。定義にないParquetの列やSQL結果の型は推論しません。[説明付きの設定例](examples/validation/job.yml)と[出力仕様](docs/SPEC.md#43-description-とmarkdownドキュメント)を参照してください。

```sh
dxt doc examples/validation/job.yml > job.md
```

業務パラメーターはジョブ直下の `params` に宣言し、`--param X=Y` / `-p X=Y` で渡します。`type` に `string`・`decimal`・`date`・`time`・`timestamp`・`boolean` を指定できます。CLI値はテキストとして渡し、SQL式の `default` またはCLI値を宣言型へ変換します。変換できない値は計画前に設定エラーになります。`decimal` の精度・小数桁は定数の値から自動で決まり、`precision` / `scale` は指定しません。型を省略した場合は従来どおり、CLI値は文字列、既定値はSQL式の型を使います。`default` がない宣言は必須で、未宣言名・重複指定もエラーになります。SQLや各 `when` から `${X}` をバインド変数として参照できます。[詳細](docs/SPEC.md#41-業務パラメーター)を参照してください。

```yaml
params:
  branch: {type: string}
  business_date: {type: date, default: CURRENT_DATE}
  minimum_amount: {type: decimal, default: 0}
  cutoff_time: {type: time, default: "TIME '18:00:00'"}
  started_at: {type: timestamp, default: CURRENT_TIMESTAMP}
  enabled: {type: boolean, default: true}
```

```sh
dxt run job.yml -p branch=tokyo --param business_date=2026-11-06
```

SQLでは引用符の外に `${名前}` を書きます。文字列・日付・数値等の値を型付きでバインドするため、文字列パラメーターも引用符で囲む必要はありません。SQLの文字列リテラル・引用符付き識別子・コメント内の `${名前}` はそのまま保持します。

```yaml
sql: |
  SELECT * FROM sales
  WHERE region = ${branch} AND business_date = ${business_date}
```

同じレイアウトのファイルは、入力の `path` に配列で指定できます。次の例では `SELECT * FROM sales` で1月分、2月分の順に全行を取得できます。各ファイルの行順と重複行はそのまま保たれます。

```yaml
input:
  - id: sales
    format: csv
    path: [sales01.csv, sales02.csv]
    encoding: utf-8
    fields:
      - {name: customer_id}
      - {name: amount, type: decimal, precision: 9, scale: 2}
```

CSV のヘッダーは各ファイルで読み取ります。配列には1件以上のパスを指定してください。`--input.sales.path=other.csv` を渡すと、配列全体を1ファイルで置き換えます。[複数ファイルの入力仕様](docs/SPEC.md#61-共通項目)も参照してください。

出力の `path` にも配列を指定できます。次の例では SQL を1回実行し、生成した CSV を2か所に保存します。圧縮を指定した場合も、圧縮後のバイト列をそのままコピーします。

```yaml
output:
  - id: result
    sql: SELECT * FROM sales
    format: csv
    path: [out/sales.csv, archive/sales.csv]
    encoding: utf-8
```

各出力先の親ディレクトリはあらかじめ作成し、一時ディレクトリと同じファイルシステム・マウント上に置いてください。既定では1か所でも出力が存在すると処理を中止します。`mode: overwrite` は全出力先に適用されます。`--output.result.path=other.csv` は配列全体を1つの出力先に置き換えます。Lua プラグインの `path` は入出力ともに単一の文字列です。[公開時の保証と制限](docs/SPEC.md#122-公開の保証と限界)も参照してください。

入出力の `path` では `${名前}` でパラメーターを展開できます。日付は `2026-11-07` の形式になり、CLIから渡した値も利用できます。YAMLの相対パスは記述元のYAML、CLIで上書きした相対パスは実行ディレクトリを基準に、展開後に解決します。

```yaml
input:
  - id: sales
    path: "data/sales_${business_date}.csv"
    # format・encoding・fieldsも通常どおり指定
output:
  - id: result
    path: "out/${branch}_${business_date}.csv"
    # format・encoding・sqlも通常どおり指定
```

`${名前}` の未宣言名・NULL・不正な構文は設定エラーです。文字列として `${名前}` をファイル名に含める場合は `\${名前}` と記述します。YAMLでは `path: 'out/\${名前}.csv'` のように単一引用符を使うと、そのまま書けます。CLIにテンプレートを渡す場合は `'--output.result.path=out_${business_date}.csv'` のように引用して、シェルによる展開を防ぎます。[パス展開の規則](docs/SPEC.md#42-ファイルパスへのパラメーター展開)を参照してください。

Apache アクセスログは `format: apache` で入力できます。`apache: {format: common}` は Common Log Format、`apache: {format: combined}`（省略時の既定値）は Combined Log Format です。`encoding` と、ログの順序で7列（common）または9列（combined）の `fields` を指定します。日時の角括弧とリクエスト・ヘッダーの引用符を外し、Apache のエスケープを復元します。欠損値の `-` は NULL となるため、その列には `nullable: true` を指定してください。gzip / zstd 圧縮入力にも対応します。[Apache → CSV の設定例](examples/apache/job.yml)と[詳細仕様](docs/SPEC.md#621-apache-アクセスログ入力専用)を参照してください。

カスタム形式では `apache.format: custom` と `apache.log_format` に Apache の `LogFormat` 文字列を指定し、`%%` を除く変換指定子の出現順に `fields` を定義します。仮想ホスト・処理時間・任意ヘッダー・日時書式・条件付き指定子を使えます。`%U%q` はパスとクエリーの2列に分けます。[カスタム形式の設定例](examples/apache/custom.yml)を参照してください。

```yaml
apache:
  format: custom
  log_format: '%v %h %t "%r" %>s %b %D'
# fields は vhost, host, logged_at, request, status, bytes, duration_us の順に7列
```

CSV の外部ヘッダー名が SQL 列名と異なる場合は、`input.fields` に `{name: customer_id, source_name: 顧客コード}` と指定します。SQL では `customer_id` を参照し、省略時は `name` と照合します。ヘッダー付き CSV では列順・列数も一致させます。JSONL 入力では `source_name` が JSON のキー名になります。

`format: jsonl` は、1行に1つの JSON オブジェクトを持つ UTF-8 ファイルを読み書きします。入力には `fields` を指定し、出力のキーと値は SQL 結果から決まります。入出力ともに `compression: gzip` / `zstd` を指定できます。[JSONL の詳細仕様](docs/SPEC.md#622-jsonl)

```yaml
input:
  - id: orders
    format: jsonl
    path: orders.jsonl
    fields:
      - {name: customer_id, source_name: 顧客コード}
      - {name: amount, type: decimal, precision: 12, scale: 2}
output:
  - id: totals
    format: jsonl
    path: totals.jsonl
    sql: SELECT customer_id, SUM(amount) AS total FROM orders GROUP BY customer_id
```

入力・出力の `path` は YAML では省略でき、`check`・`explain`・`run` の引数で `--input.<id>.path` / `--output.<id>.path` として指定できます。引数は YAML の値より優先し、引数の相対パスはコマンド実行時のカレントディレクトリから解決します。各ファイルのパスは YAML または引数のいずれかで必ず指定してください。存在しない ID、空のパス、同じ引数の重複指定は設定エラーです。`=` で値を結ぶ形式と、空白で区切る形式の両方を使えます。

```sh
dxt run job.yml --input.sales.path=sales.csv --output.totals.path=totals.csv
```

ジョブ直下の `exit_codes: {"2": 8, "3": 12, "4": 16, "5": 20}` で、CLIが返す終了コードを置き換えられます。キーは既定コードの文字列、値は0〜255の整数です。未指定のコードはそのまま返し、終了ログには置換前の `original_exit_code` と置換後の `exit_code` を記録します。[適用範囲と規則](docs/SPEC.md#141-終了コードの置換)、[正常終了・入力／出力エラーのサンプル](examples/exit_codes/job.yml)を参照してください。

固定長・CSV の各組み合わせ、文字コード、24型、読み戻し、異常系のサンプルと一括検証手順は [examples/README.md](examples/README.md) を参照してください。

`format: lines` は COBOL の LINE SEQUENTIAL に対応する行単位の形式です。`fields` でバイト位置・幅を定義し、短い入力行は半角空白でレイアウト幅まで補完します。空行も1レコードとし、最終行の改行省略を認めます。`lines.line_ending` は `lf`（既定）/ `crlf`、出力の末尾空白は既定で除去し、`lines.trim_trailing_spaces: false` で保持できます。幅超過や項目内の改行はエラーです。文字項目・bstring・FILLER、UTF-16 等の文字コード、gzip / zstd に対応します。[仕様](docs/SPEC.md#631-lines-の境界と空白補完)と[短い行・空行・読み戻しのサンプル](examples/lines/job.yml)を参照してください。

`format: rdw` は `rdw: {bdw: true, spanned: true}` でBDW付きのspannedレコードを読み書きできます。両フラグは独立した真偽値で、既定はともに `false` です。BDW内のRDW / SDWを検証し、分割された本体は結合してから項目を解析します。出力ではブロックへの格納・必要な分割・最終ブロックの書き出しを行います。通常BDWに対応し、extended BDWは対象外です。[4通りの設定と長さの定義](docs/SPEC.md#64-rdw-の境界と可変長項目)、[変換・読み戻しのサンプル](examples/rdw_framing/job.yml)を参照してください。

`format: lua` で LuaJIT のプラグインを外部テーブルとして定義し、データベース等のデータを SQL から参照できます。出力では `mode: append`（追記）・`overwrite`（全件置換）・`merge`（キーによる UPSERT）を指定できます。共有ライブラリは `LD_LIBRARY_PATH` 等による検索と直接パス指定に対応します。[外部テーブル API](docs/LUA_PLUGINS.md) と、[SQLite の JOIN・集計・書き込みサンプル](examples/sqlite/README.md)を用意しています。

Lua は既定で無効です。信頼できるコードに限り、`dxt run --allow-lua job.yml` のように実行者が明示許可してください。`check` / `explain` でも許可するとトップレベルを評価します。FFI は実行プロセスと同じ権限を持ち、サンドボックスではありません。[リスク・対策・隔離の設計](docs/LUA_SECURITY.md)を参照してください。

ジョブ直下の `lua.variables` で初期値を定義すると、各 Lua プラグインから `dxt.job` を通してジョブ全体の変数を共有できます。カウンターや設定値のほか、必要なら FFI のハンドル等も保持できます。任意の `lua.path` で開始・終了処理を指定できます。[共有変数のサンプル](examples/lua_job/README.md)を参照してください。

SQL では Unicode 日時パターンを受け取る `icu_to_char`・`icu_to_date`・`icu_to_timestamp`・`icu_to_time` を使えます。第3引数のロケールは既定 `en-US` で、`ja-JP-u-ca-japanese` により ICU の和暦を選べます。日付の戻り値は Date32、時刻は Time64(us)、タイムスタンプは Timestamp(us, UTC) です。[引数・対応範囲](docs/SPEC.md#101-icu-日時関数)を参照してください。

```sql
SELECT icu_to_char(DATE '2026-10-28', 'GGGGy年M月d日', 'ja-JP-u-ca-japanese');
-- 令和8年10月28日
SELECT icu_to_date('R08/10/28', 'GGGGGyy/MM/dd', 'ja-JP-u-ca-japanese');
-- 2026-10-28
SELECT icu_to_timestamp('令和元年5月1日 00:00', 'GGGGy年M月d日 HH:mm',
                        'ja-JP-u-ca-japanese', 'Asia/Tokyo');
-- 2019-04-30T15:00:00Z
SELECT icu_to_time('13:02:03', 'HH:mm:ss');
-- 13:02:03
```

`cobol_to_char(数値, 書式)` は COBOL の数値 PICTURE 編集を行います。`9`・`Z`・`*`、桁区切り、前後の符号、`CR` / `DB`、固定・浮動の `$`、`9(n)` 等の繰り返しに対応し、空白を含む固定幅の文字列を返します。Decimal と整数は浮動小数点を経由せず処理します。数値編集項目への `MOVE` と同じく、書式からはみ出す整数部の上位桁と小数部の下位桁は切り捨てます。[対応書式と制限](docs/SPEC.md#102-cobol-数値フォーマット関数)を参照してください。

```sql
SELECT cobol_to_char(1234.56, 'ZZZ,ZZ9.99');  -- '  1,234.56'
SELECT cobol_to_char(-123.45, 'ZZZ9.99CR');   -- ' 123.45CR'
SELECT cobol_to_char(123.45, '$$$$9.99');     -- ' $123.45'
SELECT cobol_to_char(123.45, '9(5)V99');      -- '0012345'
```

ジョブ直下に `cobol: {mode: fujitsu-18}` を指定すると、SQL で `cobol_compute(式, scale)` と `cobol_compute_rounded(式, scale)` を使えます。式中の固定小数点の四則演算を選択した COBOL 方式で評価し、指定した小数桁で切り捨て、または `ROUNDED` を適用します。`scale` は必須で、整数を受け取る場合は `0` を指定します。 [対応モードと計算規則](docs/SPEC.md#105-cobol-固定小数点演算)

CSV・fixed・RDW の入力定義は全列の名前・型を指定します。CSV の未引用の空フィールドは NULL、引用した空フィールドは空文字です。`output.fields` の部分指定では SQL の列順を保ったまま書式を設定できます。fixed / RDW は全物理項目を定義し、隙間は名前のない FILLER で明示します。24種類の型、文字コード、ビット列、日時パターン、NULL 表現を共通のレイアウトで処理します。

ゾーン / パック10進数に加え、バイナリ整数型 `int-le` / `int-be` / `uint-le` / `uint-be` にも `scale` を指定できます。格納整数123は `scale: 2` で1.23、`scale: -3` で123000、`precision: 3, scale: 6` で0.000123となり、COBOL の `V` と両側の `P` に対応します。scale を指定したバイナリ整数は SQL で Decimal として扱い、指定を省略すれば従来の整数型になります。[設定例と桁数の規則](docs/SPEC.md#73-type-の一覧)を参照してください。

fixed / RDW の `type: bstring` は元のバイト列を保持し、SQL には Binary として渡します。`length` はバイト数です。`space_char`（既定は半角空白）を `encoding` で変換したバイト列で trim・幅埋めを行い、本体はデコードしません。入力の既定 trim は固定幅で `right`、`length: rest` で `false` です。`trim: false` なら元の埋め文字も保持します。EBCDIC の項目をそのまま `ORDER BY` するとバイト順になります。[バイト保持・ソート・JOIN・読み戻しのサンプル](examples/bstring/job.yml)を用意しています。

`icu_decode(binary, encoding [, length [, space_char]])` は文字列へ、`icu_encode(text, encoding [, length [, space_char]])` はバイナリへ変換します。任意の `length` は指定文字コード上のバイト数で、不足分を右側に埋め、超過はエラーにします。空白は保持します。DataFusion 標準の Binary と文字列の比較では文字列側が UTF-8 バイト列へ変換されるため、異なる文字コードの文字を照合する場合は明示的に変換してください。[引数と制限](docs/SPEC.md#103-文字列とバイナリの文字コード変換)を参照してください。

```sql
SELECT icu_decode(code, 'cp939') AS code FROM mainframe;
SELECT * FROM mainframe m JOIN customers c
  ON m.code = icu_encode(c.code, 'cp939');
SELECT icu_encode('あ', 'cp932', 4); -- X'82A02020'（4バイト）
```

文字コードを指定する文字列関数として `icu_length`、`icu_substr`、`icu_left` / `icu_right`、`icu_trim` / `icu_ltrim` / `icu_rtrim`、`icu_lpad` / `icu_rpad`、`icu_upper` / `icu_lower`、検索・置換・繰り返しを使えます。第2引数は文字コード、長さ・位置はバイト単位です。Binary は元バイトを使い、文字列引数は指定コードへ変換します。バイト列を返す関数の戻り値は Binary です。[全関数と引数](docs/SPEC.md#104-文字コードを指定する文字列関数)を参照してください。

```sql
SELECT icu_rtrim(code, 'cp939');
SELECT icu_rpad(code, 'cp939', 10);
SELECT icu_length('あ', 'cp932');         -- 2
SELECT icu_substr('あい', 'cp932', 3, 2); -- X'82A2'
SELECT icu_decode(icu_trim(icu_encode('　日本　', 'cp932'), 'cp932', '　'), 'cp932');
-- 日本
```

全角空白は `pattern` に `'　'` を指定します。CP932・JEF・UTF-16LE / BE の2バイト単位に加え、CP930 / CP939 / ISO-2022-JP のシフト状態も処理します。[全角空白の trim・幅埋めのサンプル](examples/bstring/fullwidth.yml)を用意しています。padding は長さ超過や埋めきれない幅をエラーにし、切り詰めません。

文字項目の `input.fields` / `output.fields` には `trim: false | left | right | both` を指定できます。`false` は保持、`left` は先頭、`right` は末尾、`both` は両端の空白を除去します。`space_char` で指定した文字が対象です。固定幅出力では trim 後に項目幅まで再度埋めます。例えば長さ5・`trim: both` の項目に `"  A  "` を出力すると `"A    "` になります。[省略時の動作と詳細](docs/SPEC.md#74-文字項目日付時刻binarybits)を参照してください。

`encoding` は従来の UTF-8・CP932 等に加え、[jtc-utils](https://docs.rs/jtc-utils/0.2.1/jtc_utils/charset/) の `jef`、`x-fujitsu-ebcdic-ascii`、`x-fujitsu-ebcdic-kana`、`x-fujitsu-ebcdic-lower`、`cp930`、`cp939`、`cp942`、`cp942c`、`cp943c` に対応します。例えば IBM の漢字混在データは `encoding: cp939` と指定します。JEF は2バイトの漢字コード専用で、固定長・RDW の文字項目の埋め文字には `space_char: "　"` を指定してください。CP930 / CP939 の文字項目は SO/SI を含む独立した文字列として扱い、`length` はシフト制御バイトを含むバイト数です。不正なバイト列と変換不能文字はエラーになります。[文字コードの詳細](docs/SPEC.md#65-encoding-の解決と文字コード変換)を参照してください。

fixed / RDW の input/output では、項目に `when: "record_type = 'H'"` のような Boolean の SQL 式を指定し、レコード条件に応じて同じバイト領域を別の項目として扱えます。入力の条件式は `when` のない共通項目、出力の条件式は SQL の結果列を参照します。条件が TRUE の項目だけを読み書きし、非該当の入力列は NULL になります。`AND` / `OR` / `IN` / `IS NULL` やスカラー関数も利用できます。[ヘッダー・明細・トレーラーのサンプル](examples/conditional_records/job.yml)と[詳しい規則](docs/SPEC.md#711-レコード条件付き項目定義)を参照してください。

固定長・lines・RDWの項目に `repeat: 3` を指定すると固定回数の配列、`repeat: {count_field: item_count, min: 0, max: 10}` なら `item_count` の値を回数に使う配列になります。子 `fields` を持つグループの繰り返し・入れ子にも対応し、SQLでは `items[1]['code']` や `UNNEST(items)` で参照できます。fixed / linesは最大回数分の領域を確保し、RDWは実件数分だけを書きます。有効な配列の長さと指定回数の不一致、件数のNULL・範囲外はエラーです。[仕様](docs/SPEC.md#712-repeat-と階層項目)と[変換・読み戻しの例](examples/repeat/job.yml)を参照してください。

配列・グループ・子項目に `when` を指定でき、非該当の項目は入力ではNULL、出力では読み飛ばします。RDWでは配列の後ろに `length: rest` を置けます。繰り返すグループの内部で使う場合は、グループの `length` で1要素の境界を指定します。[条件付き配列と残余項目の例](examples/repeat/conditional.yml)を用意しています。

すべての形式の input/output に `check` を指定できます。`when` の SQL 式が TRUE のレコードに対し、`error` はメッセージを標準エラーへ出して異常終了、`warn` は標準エラーへ出して継続、`info` は標準出力へ出して継続します。入力ではデコード後の全公開列、出力では SQL 結果の列を参照できます。複数のチェックは配列で指定し、記載順に実行します。メッセージは文字列のまま JSON ログに記録します。[継続・異常終了のサンプル](examples/checks/job.yml)を用意しています。

```yaml
check:
  - when: "amount < 0"
    level: error
    message: "金額が負のため異常終了します。"
```

全体の件数・合計等は `input.after`、`process.before` / `after`、`output.before` で検査できます。例えば `after: {when: "COUNT(*) = 0", level: error, message: "入力が0件です。"}` は0件の入力で異常終了します。各ルールは0件でも1回評価し、TRUEで指定動作を行います。`process.before` では検査対象の直接参照テーブルを `from` に指定します（参照先が1つなら省略可）。検査する境界は一時ファイルへ保存して再利用し、複数出力でも検査を繰り返しません。[設定例](examples/validation/job.yml)と[詳細](docs/SPEC.md#681-集計チェック)を参照してください。

CSV・固定長・RDW は、入力・出力それぞれの直下に `compression: gzip` または `compression: zstd` を指定すると、ファイル全体をストリームで展開・圧縮します。省略時は非圧縮で、拡張子による自動判定は行いません。入力の展開後に文字コード変換・レコード解析を行い、出力は文字コード変換・レコード組み立て後に圧縮します。[圧縮形式の相互変換と読み戻しのサンプル](examples/compression/job.yml)を用意しています。

```yaml
input:
  - id: data
    format: csv
    path: input.csv.gz
    compression: gzip
    encoding: utf-8
    fields: [{name: value}]
output:
  - id: result
    format: csv
    path: output.csv.zst
    compression: zstd
    encoding: utf-8
    sql: SELECT * FROM data
```

Parquet は入力ファイルのスキーマとSQL結果の型を使用し、`fields`・`encoding` を指定しません。文字列・数値・日時・バイナリ・NULLに加え、リストや構造体もArrowのまま受け渡します。列名は他の形式と同じ `[a-z][a-z0-9_]*` の規則です。

```yaml
input:
  - {id: data, format: parquet, path: input.parquet}
output:
  - id: result
    format: parquet
    path: output.parquet
    sql: SELECT * FROM data
    parquet: {compression: zstd, row_group_size: 8192}
```

`parquet` は出力専用の省略可能な設定です。`compression` は `snappy`（既定）・`uncompressed`・`zstd`・`gzip`・`brotli`・`lz4_raw`、`row_group_size` は行グループの最大行数（既定8,192）です。Parquetではデータセット直下の `compression` は指定せず、出力の `parquet.compression` を使います。入力の圧縮方式はファイルから読み取ります。スキーマを持つ0行ファイルも扱えます。CSV・固定長・RDWとの相互変換やJOINも同じSQLで実行でき、[CSV → Parquet → CSVのサンプル](examples/parquet/job.yml)を用意しています。

`import` はマップ・配列・スカラーの位置で利用でき、マップは利用側を優先して再帰マージし、配列は置換します。`process` は不要なら省略でき、`process: []` と同じ扱いになります。処理 SQL は前方参照できる名前付きビューです。元ファイル順を内部キーで伝搬し、JOIN、集約、DISTINCT、集合演算、明示ソートと LIMIT の順序を確定します。順序伝搬を実装していない演算は計画時にエラーになります。

通常の入出力は有界バッファで逐次処理し、DataFusion のメモリプールと spill を使用します。`--memory-limit` は DataFusion 管理下の上限で、プロセス全体のメモリ上限ではありません。全出力の書き込み・同期が完了した後に公開します。`--temp-dir` は出力先と同一ファイルシステム・同一マウントに置いてください。既定は OS の一時ディレクトリです。

作業領域は `tempfile` で管理します。Linux では作業領域と spill を `0700`、一時ファイルと新規出力を `0600` で作成します。Windows では一時フォルダーのアクセス権を継承します。`--temp-dir` を指定する場合は、そのフォルダーに適切なアクセス権を設定してください。上書き時には既存出力の所有者とアクセス権を公開前に引き継ぎ、引き継げなければ全出力の公開を中止します。Linux では mode / 所有者 / グループ / POSIX ACL、Windows では所有者 / グループ / DACL / 整合性ラベルを扱います。Windows の継承 ACE は明示 ACE として保持し、その後の親からの継承を無効にします。詳細と制限は [公開仕様](docs/SPEC.md#122-公開の保証と限界) を参照してください。

固定長ファイルの単純READ/WRITEとの差と、CSV・Parquetの測定結果は [ベンチマーク](docs/benchmark.md) にまとめています。

非圧縮の固定長入力のデコードと固定長出力のエンコードは `--threads` に応じて並列実行し、結果は元の行順で受け渡し・書き込みします。バッチ数・サイズを制限し、メモリ設定が小さい場合は同時実行数も抑えます。単純な UTF-8 文字列1項目（NULL 判定の正規表現なし）や binary 1項目、1スレッド指定では直列変換を使い、並列化の追加コストを避けます。展開後サイズの上限推定が大きい入力も、実サイズを確認する従来の経路を使います。

圧縮された固定長入力は先頭から逐次展開してレコードを読みます。固定長出力の並列エンコードは圧縮時も利用し、順番を揃えたバイト列を1つの圧縮ストリームへ渡します。gzipの連結メンバー・zstdの連結フレームにも対応します。全入力のチェックサム・末尾まで検査するには `check --scan` を使ってください。

CSV は文字コード変換と引用状態を保つ字句解析を逐次実行し、解析済みのバッチの型変換と、出力バッチのCSV整形を `--threads` に応じて並列実行します。出力の文字コード変換・圧縮・書き込みは元順に行い、ISO-2022-JP等の状態と圧縮バイト列の再現性を保ちます。軽いUTF-8文字列1項目などは直列処理を使います。

Parquet入力は行グループを並列デコードし、ファイルの行順に返します。グループ全体をArrow配列として保持せず、バッチ単位で受け渡します。グループ境界の端数をまとめ、直列時と同じバッチ境界を維持します。並列変換は共有の上限と有界チャネルで制限し、1スレッド指定や小さいメモリ設定では直列経路を使います。Parquet出力は逐次処理です。[Parquet・CSV並列化の測定結果](benchmarks/PARALLEL_FORMATS.md)と[以前のCSV高速化](benchmarks/CSV.md)を参照してください。

式サブクエリ（スカラー、`EXISTS`、`IN` / `NOT IN`）、`DISTINCT ON`、`UNNEST` に対応します。スカラーサブクエリは 0 行なら NULL、複数行ならエラーです。`IN` は NULL による UNKNOWN と空集合を区別します。`DISTINCT ON` は指定された `ORDER BY`、同順位なら元の行順で代表行を選びます。`ORDER BY` がない場合は最初に現れた行を採用します。`UNNEST` は元の行順と配列の要素順を保ち、複数配列・入れ子の配列にも対応します。空配列と NULL 配列は 0 行、配列内の NULL は NULL の行になります。

相関集約や相関 `EXISTS` / `IN` は利用できますが、相関サブクエリ内の `LIMIT` / `OFFSET` や、`HAVING` で行を除く相関スカラー集約を `EXISTS` / `IN` で調べる形式など、DataFusion の非相関化で処理できない組み合わせは計画時エラーになります。公開処理は Linux（`renameat2`）と Windows のローカル NTFS（ハンドルによる rename）に対応します。Windows のネットワーク共有・FAT / exFAT は対象外です。

実行ログは標準エラーへの JSON Lines、`check` / `explain` の結果は標準出力です。終了コードは成功 `0`、設定 `2`、入力 `3`、SQL・リソース `4`、出力・公開 `5` です。

`dxt$` 始まりの識別子は内部処理用の予約名です。ユーザーSQLの列名・別名・CTE名などに使うと、引用符や大文字・小文字にかかわらず計画時エラー（終了コード `4`）になります。文字列値やコメントに含めることはできます。

```sh
cargo fmt --all -- --check
cargo clippy --locked --all-targets -- -D warnings
cargo test --locked
```

固定長処理の[並列化の比較](benchmarks/PARALLEL_FIXED.md)、[Arrow 直接変換の比較](benchmarks/DIRECT_ARROW.md)、[最初の高速化前後の比較](benchmarks/OPTIMIZATION.md)、単純 READ/WRITE との[初回比較結果](benchmarks/RESULTS.md)、[再現手順](benchmarks/README.md)も参照できます。
