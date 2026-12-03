use strict;
use warnings FATAL => 'all';
use PostgreSQL::Test::Cluster;
use PostgreSQL::Test::Utils;
use Test::More;

# Initialize node
my $node = PostgreSQL::Test::Cluster->new('node');
$node->init;
$node->start;

# Create table and index
$node->safe_psql("postgres", "CREATE EXTENSION vector;");
$node->safe_psql("postgres", "CREATE TABLE tst (i serial, v sparsevec(100000));");
$node->safe_psql("postgres", "CREATE INDEX ON tst USING hnsw (v sparsevec_l2_ops);");

sub random_sparsevec
{
	my ($nnz) = @_;
	my @elements;
	my %indices;
	while (keys %indices < $nnz)
	{
		my $index = int(rand(100000)) + 1;
		if (!exists($indices{$index}))
		{
			my $value = rand();
			push(@elements, "$index:$value");
			$indices{$index} = 1;
		}
	}
	return "{" . join(",", @elements) . "}/100000";
}

my @sizes;

for (1 .. 3)
{
	for (1 .. 100)
	{
		my $embedding = random_sparsevec(int(rand(1001)));
		$node->safe_psql("postgres", "INSERT INTO tst (v) VALUES ('$embedding');");
	}

	my $size = $node->safe_psql("postgres", "SELECT pg_total_relation_size('tst_v_idx');");
	push(@sizes, $size);

	$node->safe_psql("postgres", "DELETE FROM tst WHERE i % 2 = 0;");
	$node->safe_psql("postgres", "VACUUM tst;");
}

cmp_ok($sizes[1], "<=", $sizes[0] * 1.6, "size does not increase too much");
cmp_ok($sizes[2], "<=", $sizes[0] * 2, "size does not increase too much");

done_testing();
