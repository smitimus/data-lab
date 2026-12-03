-- A customer comment may not carry an employee id.
--
-- support.ticket_comments.author_id is nullable and points at hr.employees, while
-- author_type is a closed set of agent|customer|system. A customer is not an
-- employee, so author_type='customer' with a non-null author_id means one of two
-- things: the generator wrote an employee into a customer comment, or the author_id
-- points at a real employee who is not the comment's author. Either way, a join
-- from customer comments to employees — which is how a mart would attribute agent
-- effort — would credit work to the wrong person, and it would look entirely normal
-- in the output.
--
-- The same column is legitimately NULL for 'system' comments, so that pair is
-- excluded here and asserted separately below.

select
    comment_id,
    author_type,
    author_id,
    ticket_id
from {{ ref('stg_support_ticket_comments') }}
where author_type = 'customer'
  and author_id is not null