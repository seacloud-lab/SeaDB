package parser

import (
	"bytes"
	"testing"

	"github.com/seafileltd/sea-db/engine/lexer"
)

func TestParse(t *testing.T) {
	table := []TestCase{
		{"SELECT * FROM tb_name WHERE sum > 100;", nil},
		{"SELECT * FROM tb_name WHERE sum > 100;select 1", nil},
		{"SELECT * FROM tb_name WHERE sum>100", nil},
		{"SELECT * FROM tb_name WHERE sname = '小王'", nil},
		{"SELECT * FROM tb_name WHERE date = '2011-04-08'", nil},
		{"SELECT * FROM tb_name WHERE type = TRUE", nil},
		{"SELECT * FROM tb_name WHERE address <>'' order by addtime desc", nil},
		{"SELECT * FROM tb_name WHERE id = \"text\"", nil},
		{"SELECT * FROM tb_name WHERE name LIKE '%name%'", nil},
		{"SELECT * FROM tb_name LIMIT 1 OFFSET 1", nil},
		{"SELECT * FROM tb_name WHERE age BETWEEN 0 AND 18", nil},
		{"SELECT * FROM tb_name WHERE name = 'Peter' AND age = 18", nil},
		{"SELECT name,age AS a FROM tb_name GROUP BY name, age", nil},
		{"SELECT count(age), name,age AS a FROM tb_name GROUP BY name, age", nil},
		{"SELECT count(name), name,age AS a FROM tb_name GROUP BY name, age", nil},
		{"SELECT count(*), name,age AS a FROM tb_name GROUP BY name, age", nil},
		{"SELECT count(DISTINCT age), name,age AS a FROM tb_name GROUP BY name, age", nil},
		{"SELECT count(DISTINCT age, name), name,age AS a FROM tb_name GROUP BY name, age", nil},
		{"SELECT MAX(age), name,age AS a FROM tb_name GROUP BY name, age", nil},
		{"SELECT MAX(DISTINCT age), name,age AS a FROM tb_name GROUP BY name, age", nil},
		{"SELECT min(age), name,age AS a FROM tb_name GROUP BY name, age", nil},
		{"SELECT min(DISTINCT age), name,age AS a FROM tb_name GROUP BY name, age", nil},
		{"SELECT SUM(age), name,age AS a FROM tb_name GROUP BY name, age", nil},
		{"SELECT SUM(DISTINCT age), name,age AS a FROM tb_name GROUP BY name, age", nil},
		{"SELECT AVG(age), name,age AS a FROM tb_name GROUP BY name, age", nil},
		{"SELECT AVG(DISTINCT age), name,age AS a FROM tb_name GROUP BY name, age", nil},
		{"SELECT name,age AS a FROM tb_name ORDER BY name DESC , age ASC", nil},
		{" SELECT a.name,a.age, b.name,b.age FROM tb_name1 AS a,tb_name2 AS b WHERE a.id=b.id", nil},
		{" SELECT a.name,a.age, b.name,b.age FROM tb_name1 AS a left join tb_name2 AS b ON a.id=b.id", nil},
		{" SELECT a.name,a.age, b.name,b.age FROM tb_name1 AS a left join tb_name2 AS b ON a.id=b.id left join c on c.id=b.id", nil},
		{" SELECT a.name,a.age, b.name,b.age FROM tb_name1 AS a left join (tb_name2 AS b left join c on c.id=b.id) on a.id=b.id", nil},
		{" SELECT a.name,a.age, b.name,b.age FROM tb_name1 AS a join tb_name2 AS b ON a.id=b.id", nil},
		{" SELECT a.name,a.age, b.name,b.age FROM tb_name1 AS a inner join tb_name2 AS b ON a.id=b.id", nil},
		{"SELECT .123+123", nil},
		{"SELECT .123+.123", nil},
		{"SELECT .123-123", nil},
		{"SELECT .123--123", nil},
		{"SELECT .123*123", nil},
		{"SELECT .123*.123", nil},
		{"SELECT .123/123", nil},
		{"SELECT .123/.123", nil},
		{"SELECT .123,.123", nil},
		{"SELECT .123,123", nil},
		{"SELECT .123 , 123", nil},
		{"SELECT 123&123", nil},
		{"SELECT 123|123", nil},
		{"SELECT 123<<1", nil},
		{"SELECT 123>>1", nil},
		{"SELECT ~123", nil},
		{"SELECT NOT 123", nil},
		{"SELECT * from tb1 where id in (2, 4)", nil},
		{"SELECT * from tb1 where id in list", nil},
		{"SELECT * from tb1 where id = [2.0, 4]", nil},
		{"SELECT * from tb1 where id = [2, 4.0]", nil},
		{"SELECT * from tb1 a, tb2 b where a.id <> b.id", nil},
		{"SELECT * from tb1 a, tb2 b where a.id != b.id", nil},
		{"SELECT * from tb1 a, tb2 b where a.id >= b.id", nil},
		{"SELECT * from tb1 a, tb2 b where a.id <= b.id", nil},
		{"SELECT 1 AND 2", nil},
		{"SELECT 1 OR 2", nil},
		{"SELECT 名称,日期", nil},
		{"SELECT 名称, 日期", nil},
		{"SELECT * from tb1 where (a.id + 1) * 2 = 3", nil},
		{"SELECT * from tb1 where (a and b) or (b and c and d)", nil},
		{"SELECT * from tb1 where a HAS ANY OF ('1','2','3')", nil},
		{"SELECT * from tb1 where a HAS ALL OF ('1','2','3')", nil},
		{"SELECT * from tb1 where a HAS NONE OF ('1','2','3')", nil},
		{"SELECT * from tb1 where a IS EXACTLY ('1','2','3')", nil},
		{"SELECT abs(abs(111)) from tb1", nil},
		{"SELECT today() from tb1", nil},
		{"SELECT now() from tb1", nil},
		{"delete from table", nil},
		{"delete from table where a = b", nil},
		{"insert into table values ('aaa', 100)", nil},
		{"insert into table (col1, col2) values ('aaa', 100)", nil},
		{"insert into customer (c_since, c_credit, c_credit_lim, c_discount) values  ('2023-12-07 17:46:34','GC',-10.000000)", nil},
		{"insert into table (col1, col2) values ('aaa', 100),('bbb',200)", nil},
		{"insert into table (col1, col2) values ('aaa', ('111', '222'))", nil},
		{"insert into table (col1, col2) values (1.0, (111.1, 222.2))", nil},
		{"insert into table (col1, col2) values (1, (111, 222))", nil},
		{"insert into table (col1, col2) values (true, (true, false))", nil},
		{"insert into table (col1, col2) values (1, [111, 222])", nil},
		{"update table set col1='aaa'", nil},
		{"update table set col1='aaa', col2=100 where a = b", nil},
		{"update table set col1=('aaa','bbb'), col2=1 where a = b", nil},
		{"update table set col1 = 1", nil},
		{"update table set col1 = -1", nil},
		{"update table set col1=(1.0,2.0), col2=1 where a = b", nil},
		{"update table set col1=(1,2), col2=1 where a = b", nil},
		{"update table set col1=(true,false), col2=1 where a = b", nil},
		{"update table set col1=[1,2] where a = b", nil},
		{"replace into table values ('aaa', 100)", nil},
		{"replace into table (col1, col2) values ('aaa', 100)", nil},
		{"replace into customer (c_since, c_credit, c_credit_lim, c_discount) values  ('2023-12-07 17:46:34','GC',-10.000000)", nil},
		{"replace into table (col1, col2) values ('aaa', 100),('bbb',200)", nil},
		{"replace into table(col1, col2) values('aaa', 100),('bbb',200)", nil},
		{"replace into table (col1, col2) values ('aaa', ('111', '222'))", nil},
		{"replace into table (col1, col2) values (1.0, (111.1, 222.2))", nil},
		{"replace into table (col1, col2) values (1, (111, 222))", nil},
		{"replace into table (col1, col2) values (true, (true, false))", nil},
		{"replace into table (col1, col2) values (1, [111, 222])", nil},
	}

	for _, v := range table {
		lex := lexer.New(v.in, scan)
		myLex := &SQLLexer{lex, bytes.Buffer{}, nil, nil}
		myLex.Start()
		yyParse(myLex)
		if myLex.err != v.out {
			t.Errorf("failed to assert %v != %v, sql statement: %s", myLex.err, v.out, v.in)
		}
	}

	for _, v := range table {
		_, err := Parse(v.in)
		if err != nil {
			t.Errorf("failed to parse sql statemnt: %v", err)
		}
	}
}

func TestParseMulti(t *testing.T) {
	table := []TestCase{
		{`
BEGIN;
insert into table values ('aaa', 100);
update table set col1='aaa', col2=100 where a = b;
COMMIT;
`, nil},
		{`
insert into table values ('aaa', 100);
update table set col1='aaa', col2=100 where a = b;
`, nil},
	}

	for _, v := range table {
		lex := lexer.New(v.in, scan)
		myLex := &SQLLexer{lex, bytes.Buffer{}, nil, nil}
		myLex.Start()
		yyParse(myLex)
		if myLex.err != v.out {
			t.Errorf("failed to assert %d != %d, sql statement: %s", myLex.err, v.out, v.in)
		}
	}

	for _, v := range table {
		_, err := ParseMulti(v.in)
		if err != nil {
			t.Errorf("failed to parse sql statemnt: %v", err)
		}
	}
}
